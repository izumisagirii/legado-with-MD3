package io.legado.app.domain.usecase

import io.legado.app.data.entities.AiChatMessage
import io.legado.app.domain.gateway.AiChatGateway
import io.legado.app.domain.model.AiChatPromptMessage
import io.legado.app.domain.model.AiChatReadingContext
import io.legado.app.domain.model.AiChatRunNotice
import io.legado.app.domain.model.AiChatRunSnapshot
import io.legado.app.domain.model.AiChatRunState
import io.legado.app.domain.model.AiGenerateRequest
import io.legado.app.domain.model.AiMessagePart
import io.legado.app.domain.model.AiMessagePartJson
import io.legado.app.domain.model.AiMessageRole
import io.legado.app.domain.model.AiReasoningLevel
import io.legado.app.domain.model.AiToolApprovalState
import io.legado.app.domain.model.textContent
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.uuid.Uuid

class AiChatRunManager(
    private val aiChatGateway: AiChatGateway,
    private val generationUseCase: AiChatGenerationUseCase
) {
    internal var nowMillis: () -> Long = System::currentTimeMillis
    internal var draftFlushIntervalMillis: Long = 500L
    internal var persistenceRetryDelayMillis: Long = 1_000L
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val executor = AiChatRunExecutor(generationUseCase) { nowMillis() }
    private val lock = Any()
    private val runs = mutableMapOf<String, ActiveRun>()
    private val deleting = mutableSetOf<String>()

    private val _activeRuns = MutableStateFlow<Map<String, AiChatRunSnapshot>>(emptyMap())
    val activeRuns: StateFlow<Map<String, AiChatRunSnapshot>> = _activeRuns.asStateFlow()

    private val _deletingConversations = MutableStateFlow<Set<String>>(emptySet())
    val deletingConversations: StateFlow<Set<String>> = _deletingConversations.asStateFlow()

    private val _notices = MutableStateFlow<Map<String, List<AiChatRunNotice>>>(emptyMap())
    val notices: StateFlow<Map<String, List<AiChatRunNotice>>> = _notices.asStateFlow()

    private val recoveryMutex = Mutex()
    private var recoveryCompleted = false
    private val recoveryJob: Job = scope.launch {
        try {
            ensureRecovered()
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // 保留未完成状态，后续请求会重试恢复
        }
    }

    private suspend fun ensureRecovered() {
        recoveryMutex.withLock {
            if (recoveryCompleted) return
            if (recoverStreamingMessages()) {
                recoveryCompleted = true
            }
        }
    }

    fun startNewMessage(
        conversationId: String,
        content: String,
        reasoningLevel: AiReasoningLevel,
        readingContext: AiChatReadingContext?
    ) {
        val trimmed = content.trim()
        if (trimmed.isEmpty()) return
        startRun(
            ActiveRun(
                conversationId = conversationId,
                runId = newId("run"),
                assistantMessageId = newId("message"),
                kind = RunKind.SEND,
                content = trimmed,
                targetAssistantMessageId = null,
                reasoningLevel = reasoningLevel,
                readingContext = readingContext,
                startedAt = nowMillis()
            )
        )
    }

    fun regenerate(
        conversationId: String,
        assistantMessageId: String,
        reasoningLevel: AiReasoningLevel,
        readingContext: AiChatReadingContext?
    ) {
        startRun(
            ActiveRun(
                conversationId = conversationId,
                runId = newId("run"),
                assistantMessageId = newId("message"),
                kind = RunKind.REGENERATE,
                content = null,
                targetAssistantMessageId = assistantMessageId,
                reasoningLevel = reasoningLevel,
                readingContext = readingContext,
                startedAt = nowMillis()
            )
        )
    }

    fun stop(conversationId: String, runId: String) {
        val watch = synchronized(lock) {
            val run = runs[conversationId]?.takeIf { it.runId == runId } ?: return
            when (run.snapshot.state) {
                is AiChatRunState.Running -> {
                    val job = run.job ?: return
                    if (run.cancelIntent == null) {
                        run.cancelIntent = CancelIntent.STOP
                    }
                    job.cancel()
                    run to job
                }
                is AiChatRunState.AwaitingToolConfirmation -> {
                    val pending = run.pending
                    run.pending = null
                    if (run.cancelIntent == null) {
                        run.cancelIntent = CancelIntent.STOP
                    }
                    val job = scope.launch(start = CoroutineStart.LAZY) {
                        settleStoppedAwaiting(run, pending)
                    }
                    run.job = job
                    run.snapshot = run.snapshot.copy(state = AiChatRunState.Running)
                    publishLocked()
                    job.start()
                    run to job
                }
                is AiChatRunState.PersistenceFailed -> return
            }
        }
        val stoppedJob = watch.second
        stoppedJob.invokeOnCompletion { finishStoppedRun(watch.first, stoppedJob) }
    }

    private fun finishStoppedRun(run: ActiveRun, completedJob: Job) {
        synchronized(lock) {
            if (runs[run.conversationId] === run &&
                run.snapshot.state is AiChatRunState.PersistenceFailed
            ) {
                if (run.job === completedJob) {
                    run.job = null
                    publishLocked()
                }
            } else if (runs[run.conversationId] === run) {
                run.draftJob?.cancel()
                runs.remove(run.conversationId)
                publishLocked()
            }
        }
    }

    private suspend fun settleStoppedAwaiting(
        run: ActiveRun,
        pending: PendingContinuation?
    ) {
        if (pending == null) {
            runCatching { aiChatGateway.deleteStreamingMessage(run.assistantMessageId) }
            removeRun(run)
            return
        }
        val progress = executor.resumeProgress(
            conversationId = run.conversationId,
            pending = pending.toolRun,
            thinkingElapsedMs = pending.thinkingElapsedMs
        )
        settleRun(
            run = run,
            progress = progress,
            end = RunEnd.CANCELED,
            titleCandidate = pending.titleCandidate
        )
    }

    fun confirmTool(conversationId: String, runId: String) {
        synchronized(lock) {
            val run = runs[conversationId]?.takeIf { it.runId == runId } ?: return
            val pending = run.pending ?: return
            if (run.snapshot.state !is AiChatRunState.AwaitingToolConfirmation) return
            run.pending = null
            run.snapshot = run.snapshot.copy(state = AiChatRunState.Running)
            val job = scope.launch(start = CoroutineStart.LAZY) {
                runContinuation(run, pending)
            }
            run.job = job
            publishLocked()
            job.start()
        }
    }

    fun rejectTool(conversationId: String, runId: String) {
        synchronized(lock) {
            val run = runs[conversationId]?.takeIf { it.runId == runId } ?: return
            val pending = run.pending ?: return
            if (run.snapshot.state !is AiChatRunState.AwaitingToolConfirmation) return
            run.pending = null
            run.snapshot = run.snapshot.copy(state = AiChatRunState.Running)
            val job = scope.launch(start = CoroutineStart.LAZY) {
                runRejection(run, pending)
            }
            run.job = job
            publishLocked()
            job.start()
        }
    }

    fun deleteConversation(conversationId: String) {
        val job = synchronized(lock) {
            if (conversationId in deleting) return
            deleting += conversationId
            publishDeletingLocked()
            val run = runs.remove(conversationId)
            if (run != null) {
                run.cancelIntent = CancelIntent.DELETE
                run.job?.cancel()
                run.draftJob?.cancel()
                publishLocked()
            }
            run?.job
        }
        scope.launch {
            recoveryJob.join()
            job?.join()
            try {
                aiChatGateway.deleteConversation(conversationId)
                withTimeoutOrNull(1_000L) {
                    aiChatGateway.observeConversations().first { conversations ->
                        conversations.none { it.id == conversationId }
                    }
                }
            } catch (e: Exception) {
                runCatching { recoverStreamingMessages(conversationId) }
                enqueueNotice(conversationId, e.message ?: "Failed to delete chat")
            } finally {
                synchronized(lock) {
                    deleting.remove(conversationId)
                    publishDeletingLocked()
                }
            }
        }
    }

    private fun startRun(run: ActiveRun) {
        synchronized(lock) {
            if (run.conversationId in deleting || runs.containsKey(run.conversationId)) return
            runs[run.conversationId] = run
            val job = scope.launch(start = CoroutineStart.LAZY) {
                runInitial(run)
            }
            run.job = job
            publishLocked()
            job.start()
        }
    }

    private suspend fun runInitial(run: ActiveRun) {
        val progress = AiChatRunExecutor.Progress(run.conversationId)
        var titleCandidate: TitleCandidate? = null
        try {
            val turn = prepareTurn(run, progress)
            titleCandidate = turn.titleCandidate
            val draftJob = startDraftSampler(run)
            synchronized(lock) {
                if (runs[run.conversationId] === run) {
                    run.draftJob = draftJob
                } else {
                    draftJob.cancel()
                }
            }
            val pending = try {
                executor.runInitial(
                    conversationId = run.conversationId,
                    request = turn.request,
                    parentMessageId = turn.parentMessageId,
                    progress = progress,
                    onProgress = { publishProgress(run, progress) },
                    onToolProgress = { publishToolProgress(run, progress) }
                )
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val message = "Stream interrupted: ${e.message ?: "unknown error"}"
                settleFailure(run, progress, message, RunEnd.FAILED, titleCandidate)
                return
            }
            if (pending == null) {
                settleRun(run, progress, RunEnd.COMPLETED, titleCandidate)
                return
            }
            currentCoroutineContext().ensureActive()
            if (!pauseForConfirmation(run, progress, pending, titleCandidate)) {
                settleRun(run, progress, RunEnd.CANCELED, titleCandidate)
            }
        } catch (e: CancellationException) {
            settleRun(run, progress, RunEnd.CANCELED, resolveTitleCandidate(run, progress, titleCandidate))
            throw e
        } catch (e: Exception) {
            val message = e.message?.takeIf { it.isNotBlank() } ?: "AI chat failed"
            settleFailure(
                run = run,
                progress = progress,
                message = message,
                end = RunEnd.FAILED,
                titleCandidate = resolveTitleCandidate(run, progress, titleCandidate)
            )
        }
    }

    private suspend fun settleFailure(
        run: ActiveRun,
        progress: AiChatRunExecutor.Progress,
        message: String,
        end: RunEnd,
        titleCandidate: TitleCandidate? = null
    ) {
        progress.failureMessage = message
        notify(run, message)
        settleRun(run, progress, end, titleCandidate)
    }

    private fun resolveTitleCandidate(
        run: ActiveRun,
        progress: AiChatRunExecutor.Progress,
        current: TitleCandidate?
    ): TitleCandidate? {
        if (current != null) return current
        if (run.kind != RunKind.SEND || !progress.generateTitle) return null
        return run.content?.let { TitleCandidate(it, run.reasoningLevel) }
    }

    private suspend fun prepareTurn(
        run: ActiveRun,
        progress: AiChatRunExecutor.Progress
    ): PreparedTurn {
        ensureRecovered()
        aiChatGateway.getConversation(run.conversationId) ?: error("Chat not found")
        val selectedMessages = aiChatGateway.getSelectedMessages(run.conversationId)
        return when (run.kind) {
            RunKind.SEND -> {
                val content = run.content ?: error("Missing message")
                val history = selectedMessages.map { it.toPromptMessage() }
                val userMessage = aiChatGateway.startSendStreamingTurn(
                    conversationId = run.conversationId,
                    userContent = content,
                    assistantMessageId = run.assistantMessageId
                )
                progress.parentMessageId = userMessage.id
                progress.generateTitle = history.none { it.role == AiMessageRole.ASSISTANT }
                val request = generationUseCase.buildRequest(
                    userContent = content,
                    history = history,
                    reasoningLevel = run.reasoningLevel,
                    conversationId = run.conversationId,
                    readingContext = run.readingContext
                )
                val titleCandidate = content.takeIf { progress.generateTitle }
                    ?.let { TitleCandidate(it, run.reasoningLevel) }
                PreparedTurn(
                    request = request,
                    parentMessageId = userMessage.id,
                    titleCandidate = titleCandidate
                )
            }
            RunKind.REGENERATE -> {
                val targetId = run.targetAssistantMessageId ?: error("Missing message")
                val target = selectedMessages.firstOrNull {
                    it.id == targetId && it.role == AiMessageRole.ASSISTANT
                } ?: error("Message not found")
                val parentId = target.parentMessageId ?: error("Missing parent message")
                val parent = selectedMessages.firstOrNull {
                    it.id == parentId && it.role == AiMessageRole.USER
                } ?: error("Message not found")
                progress.parentMessageId = parent.id
                val parentMessage = parent.toPromptMessage()
                val history = selectedMessages
                    .filter { it.createdAt < parent.createdAt }
                    .map { it.toPromptMessage() }
                aiChatGateway.startStreamingMessage(
                    conversationId = run.conversationId,
                    messageId = run.assistantMessageId,
                    parentMessageId = parent.id
                )
                val request = generationUseCase.buildRequest(
                    userContent = parentMessage.content,
                    history = history,
                    reasoningLevel = run.reasoningLevel,
                    conversationId = run.conversationId,
                    readingContext = run.readingContext
                )
                PreparedTurn(
                    request = request,
                    parentMessageId = parent.id,
                    titleCandidate = null
                )
            }
        }
    }

    private suspend fun runContinuation(run: ActiveRun, pending: PendingContinuation) {
        val titleCandidate = pending.titleCandidate
        val progress = executor.resumeProgress(
            conversationId = run.conversationId,
            pending = pending.toolRun,
            thinkingElapsedMs = pending.thinkingElapsedMs
        )
        try {
            val nextPending = try {
                executor.runAfterConfirmation(
                    progress = progress,
                    pending = pending.toolRun,
                    onProgress = { publishProgress(run, progress) },
                    onToolProgress = { publishToolProgress(run, progress) }
                )
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val message = e.message?.takeIf { it.isNotBlank() } ?: "AI tool failed"
                settleFailure(run, progress, message, RunEnd.CONTINUATION_FAILED, titleCandidate)
                return
            }
            if (nextPending == null) {
                settleRun(run, progress, RunEnd.COMPLETED, titleCandidate)
                return
            }
            currentCoroutineContext().ensureActive()
            if (!pauseForConfirmation(run, progress, nextPending, titleCandidate)) {
                settleRun(run, progress, RunEnd.CANCELED, titleCandidate)
            }
        } catch (e: CancellationException) {
            settleRun(run, progress, RunEnd.CANCELED, titleCandidate)
            throw e
        } catch (e: Exception) {
            val message = e.message?.takeIf { it.isNotBlank() } ?: "AI tool failed"
            settleFailure(run, progress, message, RunEnd.CONTINUATION_FAILED, titleCandidate)
        }
    }

    private suspend fun runRejection(run: ActiveRun, pending: PendingContinuation) {
        val progress = executor.resumeProgress(
            conversationId = run.conversationId,
            pending = pending.toolRun,
            thinkingElapsedMs = pending.thinkingElapsedMs
        )
        settleRun(
            run = run,
            progress = progress,
            end = RunEnd.REJECTED,
            titleCandidate = pending.titleCandidate,
            rejectedParts = executor.buildRejectedParts(pending.toolRun)
        )
    }

    private suspend fun pauseForConfirmation(
        run: ActiveRun,
        progress: AiChatRunExecutor.Progress,
        pending: PendingToolRun,
        titleCandidate: TitleCandidate?
    ): Boolean {
        val parts = partsOf(progress)
        val paused = synchronized(lock) {
            if (runs[run.conversationId] !== run || run.cancelIntent != null) {
                return@synchronized false
            }
            run.pending = PendingContinuation(
                toolRun = pending,
                thinkingElapsedMs = progress.thinkingElapsedMs,
                titleCandidate = titleCandidate
            )
            run.job = null
            run.snapshot = run.snapshot.copy(
                state = AiChatRunState.AwaitingToolConfirmation(
                    title = pending.toolCalls.joinToString { it.name },
                    description = pending.toolTrace.toString().take(2000)
                ),
                parts = parts,
                thinkingDuration = progress.thinkingDuration
            )
            run.draftParts = parts
            run.draftThinkingDuration = progress.thinkingDuration
            run.draftDirty = true
            publishLocked()
            true
        }
        if (paused) {
            flushDraftIfDirty(run)
        }
        return paused
    }

    private fun publishProgress(run: ActiveRun, progress: AiChatRunExecutor.Progress) {
        val parts = partsOf(progress)
        val duration = progress.thinkingDuration
        synchronized(lock) {
            if (runs[run.conversationId] !== run || run.cancelIntent != null) return
            run.snapshot = run.snapshot.copy(
                parts = parts,
                thinkingDuration = duration
            )
            run.draftParts = parts
            run.draftThinkingDuration = duration
            run.draftDirty = true
            publishLocked()
        }
    }

    private suspend fun publishToolProgress(
        run: ActiveRun,
        progress: AiChatRunExecutor.Progress
    ) {
        publishProgress(run, progress)
        flushDraftStrict(run)
    }

    private suspend fun settleRun(
        run: ActiveRun,
        progress: AiChatRunExecutor.Progress,
        end: RunEnd,
        titleCandidate: TitleCandidate? = null,
        rejectedParts: List<AiMessagePart>? = null
    ) {
        withContext(NonCancellable) {
            var keepRun = false
            try {
                synchronized(lock) {
                    run.draftJob?.cancel()
                    run.draftJob = null
                }
                val cancelIntent = synchronized(lock) { run.cancelIntent }
                if (cancelIntent != CancelIntent.DELETE) {
                    val effectiveEnd = if (cancelIntent == CancelIntent.STOP) {
                        RunEnd.CANCELED
                    } else {
                        end
                    }
                    val parts = resolveParts(progress, effectiveEnd, rejectedParts)
                    val parentId = progress.parentMessageId
                    if (parentId != null && parts != null) {
                        val result = persistFinal(
                            run = run,
                            parentMessageId = parentId,
                            parts = parts,
                            thinkingDuration = progress.thinkingDuration
                        )
                        if (result.persisted) {
                            if (titleCandidate != null && parts.hasMeaningfulContent()) {
                                launchTitle(
                                    run.conversationId,
                                    titleCandidate,
                                    parts.textContent()
                                )
                            }
                        } else {
                            keepRun = true
                            retainPersistenceFailure(
                                run = run,
                                pending = PendingFinalSave(
                                    parentMessageId = parentId,
                                    parts = parts,
                                    thinkingDuration = progress.thinkingDuration,
                                    titleCandidate = titleCandidate
                                ),
                                errorMessage = result.errorMessage ?: "Save failed"
                            )
                            schedulePersistenceRetry(run)
                        }
                    } else {
                        runCatching { aiChatGateway.deleteStreamingMessage(run.assistantMessageId) }
                    }
                }
            } finally {
                if (!keepRun) {
                    removeRun(run)
                }
            }
        }
    }

    private suspend fun persistFinal(
        run: ActiveRun,
        parentMessageId: String,
        parts: List<AiMessagePart>,
        thinkingDuration: Int
    ): PersistFinalResult {
        val saveError = try {
            saveAssistant(run, parentMessageId, parts, thinkingDuration)
            null
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            e
        }
        if (saveError == null) {
            return PersistFinalResult(persisted = true)
        }

        var markError: Throwable? = null
        val markedInterrupted = try {
            run.draftMutex.withLock {
                aiChatGateway.markStreamingMessageInterrupted(
                    messageId = run.assistantMessageId,
                    parentMessageId = parentMessageId,
                    parts = parts,
                    thinkingDuration = thinkingDuration
                )
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            markError = e
            false
        }
        if (markedInterrupted) {
            enqueueNotice(run.conversationId, "消息保存失败，已保留生成内容。")
            return PersistFinalResult(persisted = true)
        }

        // 转换失败时至少刷新草稿，留给下次启动恢复
        try {
            run.draftMutex.withLock {
                // 最终保存可独立重建消息，草稿是否仍存在不影响后续自动重试
                aiChatGateway.updateStreamingMessage(
                    messageId = run.assistantMessageId,
                    parts = parts,
                    thinkingDuration = thinkingDuration
                )
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // 当前进程保留 PersistenceFailed 状态，允许重试
        }

        val errorMessage = saveError.message?.takeIf { it.isNotBlank() }
            ?: markError?.message?.takeIf { it.isNotBlank() }
            ?: "Save failed"
        return PersistFinalResult(persisted = false, errorMessage = errorMessage)
    }

    private fun retainPersistenceFailure(
        run: ActiveRun,
        pending: PendingFinalSave,
        errorMessage: String
    ) {
        synchronized(lock) {
            if (runs[run.conversationId] !== run) return
            run.job = null
            run.pending = null
            run.pendingFinalSave = pending
            run.draftParts = pending.parts
            run.draftThinkingDuration = pending.thinkingDuration
            run.draftDirty = false
            run.snapshot = run.snapshot.copy(
                state = AiChatRunState.PersistenceFailed(errorMessage),
                parts = pending.parts,
                thinkingDuration = pending.thinkingDuration
            )
            publishLocked()
            enqueueNotice(run.conversationId, "消息保存失败，正在自动重试。")
        }
    }

    private fun schedulePersistenceRetry(run: ActiveRun) {
        val job = scope.launch(start = CoroutineStart.LAZY) {
            var delayMs = persistenceRetryDelayMillis
            while (isActive) {
                delay(delayMs)
                val pending = synchronized(lock) {
                    if (runs[run.conversationId] !== run) return@launch
                    if (run.snapshot.state !is AiChatRunState.PersistenceFailed) return@launch
                    run.pendingFinalSave
                } ?: return@launch
                val result = persistFinal(
                    run = run,
                    parentMessageId = pending.parentMessageId,
                    parts = pending.parts,
                    thinkingDuration = pending.thinkingDuration
                )
                if (result.persisted) {
                    val titleCandidate = pending.titleCandidate
                    if (titleCandidate != null && pending.parts.hasMeaningfulContent()) {
                        launchTitle(
                            run.conversationId,
                            titleCandidate,
                            pending.parts.textContent()
                        )
                    }
                    synchronized(lock) {
                        run.pendingFinalSave = null
                    }
                    removeRun(run)
                    return@launch
                }
                val errorMessage = result.errorMessage ?: "Save failed"
                synchronized(lock) {
                    if (runs[run.conversationId] === run) {
                        run.snapshot = run.snapshot.copy(
                            state = AiChatRunState.PersistenceFailed(errorMessage)
                        )
                        publishLocked()
                    }
                }
                delayMs = (delayMs * 2).coerceAtMost(MAX_PERSISTENCE_RETRY_DELAY_MS)
            }
        }
        val shouldStart = synchronized(lock) {
            if (runs[run.conversationId] === run) {
                run.job = job
                true
            } else {
                false
            }
        }
        if (shouldStart) {
            job.start()
        } else {
            job.cancel()
        }
    }

    private fun resolveParts(
        progress: AiChatRunExecutor.Progress,
        end: RunEnd,
        rejectedParts: List<AiMessagePart>?
    ): List<AiMessagePart>? {
        return when (end) {
            RunEnd.REJECTED -> rejectedParts
            RunEnd.COMPLETED -> partsOf(progress).takeIf { it.hasMeaningfulContent() }
            RunEnd.CANCELED -> canceledParts(progress)
            RunEnd.FAILED -> failureParts(progress, "AI chat failed")
            RunEnd.CONTINUATION_FAILED -> failureParts(progress, "AI tool failed")
        }
    }

    private fun List<AiMessagePart>.hasMeaningfulContent(): Boolean {
        return any { part ->
            when (part) {
                is AiMessagePart.Text -> part.text.isNotBlank()
                is AiMessagePart.Reasoning -> part.text.isNotBlank()
                is AiMessagePart.Tool -> {
                    part.output.isNotBlank() ||
                        part.approvalState == AiToolApprovalState.AUTO ||
                        part.approvalState == AiToolApprovalState.APPROVED
                }
                is AiMessagePart.BookResult -> true
                else -> false
            }
        }
    }

    private fun canceledParts(progress: AiChatRunExecutor.Progress): List<AiMessagePart>? {
        val parts = partsOf(progress)
        if (!parts.hasMeaningfulContent()) return null
        return parts.map { part ->
            if (part is AiMessagePart.Tool) {
                normalizeUnfinishedTool(
                    part = part,
                    pendingOutput = CANCELED_TOOL_NOT_EXECUTED,
                    executingOutput = CANCELED_TOOL_UNKNOWN
                )
            } else {
                part
            }
        }
    }

    private fun normalizeUnfinishedTool(
        part: AiMessagePart.Tool,
        pendingOutput: String,
        executingOutput: String
    ): AiMessagePart.Tool {
        if (part.output.isNotBlank()) return part
        return when (part.approvalState) {
            AiToolApprovalState.PENDING -> part.copy(
                output = pendingOutput,
                approvalState = AiToolApprovalState.DENIED
            )
            AiToolApprovalState.APPROVED -> part.copy(output = executingOutput)
            else -> part
        }
    }

    private fun failureParts(
        progress: AiChatRunExecutor.Progress,
        fallbackMessage: String
    ): List<AiMessagePart> {
        val failure = progress.failureMessage?.takeIf { it.isNotBlank() } ?: fallbackMessage
        val failureText = "请求失败：$failure"
        val text = progress.fullText.toString()
        val combinedText = if (text.isBlank()) {
            failureText
        } else {
            "$text\n\n$failureText"
        }
        return generationUseCase.buildAssistantParts(
            text = combinedText,
            reasoning = progress.fullReasoning.toString(),
            toolTrace = progress.toolTrace
        )
    }

    private suspend fun saveAssistant(
        run: ActiveRun,
        parentMessageId: String,
        parts: List<AiMessagePart>,
        thinkingDuration: Int
    ) {
        when (run.kind) {
            RunKind.SEND -> aiChatGateway.saveMessage(
                conversationId = run.conversationId,
                role = AiMessageRole.ASSISTANT,
                parts = parts,
                parentMessageId = parentMessageId,
                thinkingDuration = thinkingDuration,
                messageId = run.assistantMessageId
            )
            RunKind.REGENERATE -> aiChatGateway.saveRegeneratedMessage(
                conversationId = run.conversationId,
                role = AiMessageRole.ASSISTANT,
                parts = parts,
                parentMessageId = parentMessageId,
                thinkingDuration = thinkingDuration,
                messageId = run.assistantMessageId
            )
        }
    }

    private fun startDraftSampler(run: ActiveRun): Job = scope.launch {
        while (isActive) {
            delay(draftFlushIntervalMillis)
            flushDraftIfDirty(run)
        }
    }

    private suspend fun flushDraftIfDirty(run: ActiveRun) {
        flushDraft(run, throwOnFailure = false)
    }

    private suspend fun flushDraftStrict(run: ActiveRun) {
        flushDraft(run, throwOnFailure = true)
    }

    private suspend fun flushDraft(run: ActiveRun, throwOnFailure: Boolean) {
        run.draftMutex.withLock {
            val active = synchronized(lock) { runs[run.conversationId] === run }
            if (!active) {
                if (throwOnFailure) {
                    throw CancellationException("AI chat run is no longer active")
                }
                return@withLock
            }
            val conflict = synchronized(lock) { run.draftConflict }
            if (conflict) {
                if (throwOnFailure) {
                    throw IllegalStateException("Streaming draft is missing or no longer active")
                }
                return@withLock
            }
            val snapshot = synchronized(lock) {
                if (!run.draftDirty) {
                    null
                } else {
                    run.draftDirty = false
                    run.draftParts to run.draftThinkingDuration
                }
            } ?: return@withLock
            val updated = try {
                aiChatGateway.updateStreamingMessage(
                    messageId = run.assistantMessageId,
                    parts = snapshot.first,
                    thinkingDuration = snapshot.second
                )
            } catch (e: CancellationException) {
                restoreDraftDirty(run)
                throw e
            } catch (e: Exception) {
                restoreDraftDirty(run)
                if (throwOnFailure) throw e
                return@withLock
            }
            if (!updated) {
                synchronized(lock) {
                    if (runs[run.conversationId] === run) {
                        run.draftConflict = true
                        run.draftDirty = false
                    }
                }
                if (throwOnFailure) {
                    throw IllegalStateException("Streaming draft is missing or no longer active")
                }
            }
        }
    }

    private fun restoreDraftDirty(run: ActiveRun) {
        synchronized(lock) {
            if (runs[run.conversationId] === run) {
                run.draftDirty = true
            }
        }
    }

    private suspend fun recoverStreamingMessages(conversationId: String? = null): Boolean {
        val drafts = aiChatGateway.getStreamingMessages()
            .filter { conversationId == null || it.conversationId == conversationId }
        var allRecovered = true
        drafts.forEach { draft ->
            try {
                val parentId = draft.parentMessageId
                if (parentId == null || aiChatGateway.getConversation(draft.conversationId) == null) {
                    aiChatGateway.deleteStreamingMessage(draft.id)
                } else {
                    aiChatGateway.markStreamingMessageInterrupted(
                        messageId = draft.id,
                        parentMessageId = parentId,
                        parts = interruptedParts(draft),
                        thinkingDuration = draft.thinkingDuration
                    )
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                allRecovered = false
            }
        }
        return allRecovered
    }

    private fun interruptedParts(message: AiChatMessage): List<AiMessagePart> {
        val normalized = AiMessagePartJson.decode(message.partsJson).map { part ->
            if (part is AiMessagePart.Tool) {
                normalizeUnfinishedTool(
                    part = part,
                    pendingOutput = INTERRUPTED_TOOL_NOT_EXECUTED,
                    executingOutput = INTERRUPTED_TOOL_UNKNOWN
                )
            } else {
                part
            }
        }
        return appendInterruptionNotice(normalized, INTERRUPTED_NOTICE)
    }

    private fun appendInterruptionNotice(
        parts: List<AiMessagePart>,
        notice: String
    ): List<AiMessagePart> {
        val textIndex = parts.indexOfLast { it is AiMessagePart.Text }
        if (textIndex < 0) {
            return parts + AiMessagePart.Text(notice)
        }
        return parts.mapIndexed { index, part ->
            if (index == textIndex) {
                val text = (part as AiMessagePart.Text).text
                AiMessagePart.Text(if (text.isBlank()) notice else "$text\n\n$notice")
            } else {
                part
            }
        }
    }

    internal suspend fun awaitRecovery() {
        ensureRecovered()
    }

    private fun launchTitle(
        conversationId: String,
        candidate: TitleCandidate,
        assistantContent: String
    ) {
        scope.launch {
            val title = try {
                generationUseCase.generateTitle(
                    userContent = candidate.userContent,
                    assistantContent = assistantContent,
                    reasoningLevel = candidate.reasoningLevel,
                    conversationId = conversationId
                )
            } catch (_: Exception) {
                candidate.userContent.take(24)
            }
            if (title.isNotBlank()) {
                runCatching {
                    aiChatGateway.updateGeneratedConversationTitle(conversationId, title)
                }
            }
        }
    }

    private fun partsOf(progress: AiChatRunExecutor.Progress): List<AiMessagePart> {
        return generationUseCase.buildAssistantParts(
            text = progress.fullText.toString(),
            reasoning = progress.fullReasoning.toString(),
            toolTrace = progress.toolTrace
        )
    }

    private fun removeRun(run: ActiveRun) {
        synchronized(lock) {
            run.draftJob?.cancel()
            if (runs[run.conversationId] === run) {
                runs.remove(run.conversationId)
                publishLocked()
            }
        }
    }

    private fun publishLocked() {
        _activeRuns.value = runs.mapValues { it.value.snapshot }
    }

    private fun publishDeletingLocked() {
        _deletingConversations.value = deleting.toSet()
    }

    private fun notify(run: ActiveRun, message: String) {
        enqueueNotice(run.conversationId, message)
    }

    private fun enqueueNotice(conversationId: String, message: String) {
        val notice = AiChatRunNotice(
            id = newId("notice"),
            conversationId = conversationId,
            message = message
        )
        synchronized(lock) {
            val current = _notices.value
            _notices.value = current +
                (conversationId to (current[conversationId].orEmpty() + notice))
        }
    }

    fun acknowledgeNotice(conversationId: String, noticeId: String) {
        synchronized(lock) {
            val current = _notices.value
            val conversationNotices = current[conversationId] ?: return
            val remaining = conversationNotices.filterNot { it.id == noticeId }
            if (remaining.size == conversationNotices.size) return
            _notices.value = if (remaining.isEmpty()) {
                current - conversationId
            } else {
                current + (conversationId to remaining)
            }
        }
    }

    private fun AiChatMessage.toPromptMessage(): AiChatPromptMessage {
        val parts = AiMessagePartJson.decode(partsJson)
        return AiChatPromptMessage(
            role = role,
            content = parts.textContent(),
            parts = parts,
            createdAt = createdAt
        )
    }

    private fun newId(prefix: String): String =
        "${prefix}_${Uuid.random().toString().replace("-", "")}"

    private enum class RunKind {
        SEND,
        REGENERATE
    }

    private enum class RunEnd {
        COMPLETED,
        FAILED,
        CONTINUATION_FAILED,
        REJECTED,
        CANCELED
    }

    private enum class CancelIntent {
        STOP,
        DELETE
    }

    private data class TitleCandidate(
        val userContent: String,
        val reasoningLevel: AiReasoningLevel
    )

    private data class PreparedTurn(
        val request: AiGenerateRequest,
        val parentMessageId: String,
        val titleCandidate: TitleCandidate?
    )

    private data class PendingContinuation(
        val toolRun: PendingToolRun,
        val thinkingElapsedMs: Long,
        val titleCandidate: TitleCandidate?
    )

    private data class PendingFinalSave(
        val parentMessageId: String,
        val parts: List<AiMessagePart>,
        val thinkingDuration: Int,
        val titleCandidate: TitleCandidate?
    )

    private data class PersistFinalResult(
        val persisted: Boolean,
        val errorMessage: String? = null
    )

    private class ActiveRun(
        val conversationId: String,
        val runId: String,
        val assistantMessageId: String,
        val kind: RunKind,
        val content: String?,
        val targetAssistantMessageId: String?,
        val reasoningLevel: AiReasoningLevel,
        val readingContext: AiChatReadingContext?,
        val startedAt: Long
    ) {
        var snapshot: AiChatRunSnapshot = AiChatRunSnapshot(
            runId = runId,
            conversationId = conversationId,
            assistantMessageId = assistantMessageId,
            state = AiChatRunState.Running,
            parts = emptyList(),
            thinkingDuration = 0,
            startedAt = startedAt
        )
        var job: Job? = null
        var draftJob: Job? = null
        val draftMutex = Mutex()
        var draftParts: List<AiMessagePart> = emptyList()
        var draftThinkingDuration: Int = 0
        var draftDirty: Boolean = false
        var draftConflict: Boolean = false
        var pending: PendingContinuation? = null
        var pendingFinalSave: PendingFinalSave? = null
        var cancelIntent: CancelIntent? = null
    }

    private companion object {
        const val INTERRUPTED_TOOL_NOT_EXECUTED = "生成已中断，此工具调用未执行。"
        const val INTERRUPTED_TOOL_UNKNOWN = "生成已中断，工具执行状态未知，可能已执行。"
        const val CANCELED_TOOL_NOT_EXECUTED = "用户已停止本次请求，此工具调用未执行。"
        const val CANCELED_TOOL_UNKNOWN = "用户已停止本次请求，工具执行状态未知，可能已执行。"
        const val INTERRUPTED_NOTICE =
            "请求失败：生成已中断（应用在系统后台被终止），以上为已保存内容。"
        const val MAX_PERSISTENCE_RETRY_DELAY_MS = 30_000L
    }
}

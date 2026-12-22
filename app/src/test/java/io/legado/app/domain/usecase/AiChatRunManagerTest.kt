package io.legado.app.domain.usecase

import io.legado.app.data.entities.AiChatConversation
import io.legado.app.data.entities.AiChatMessage
import io.legado.app.data.entities.AiMemory
import io.legado.app.data.entities.AiModelProfile
import io.legado.app.data.entities.AiProviderProfile
import io.legado.app.data.entities.AiTaskPreset
import io.legado.app.domain.gateway.AiChatGateway
import io.legado.app.domain.gateway.AiMemoryGateway
import io.legado.app.domain.gateway.AiProfileGateway
import io.legado.app.domain.gateway.AiStreamEvent
import io.legado.app.domain.gateway.AiTextGateway
import io.legado.app.domain.gateway.AiToolGateway
import io.legado.app.domain.model.AiAvailableModel
import io.legado.app.domain.model.AiChatPromptMessage
import io.legado.app.domain.model.AiGenerateRequest
import io.legado.app.domain.model.AiGenerateResponse
import io.legado.app.domain.model.AiGenerationParams
import io.legado.app.domain.model.AiMessagePart
import io.legado.app.domain.model.AiMessagePartJson
import io.legado.app.domain.model.AiMessageRole
import io.legado.app.domain.model.AiMessageStatus
import io.legado.app.domain.model.AiModelConfig
import io.legado.app.domain.model.AiModelDraft
import io.legado.app.domain.model.AiProfileDraft
import io.legado.app.domain.model.AiProviderConfig
import io.legado.app.domain.model.AiProviderDraft
import io.legado.app.domain.model.AiProtocol
import io.legado.app.domain.model.AiReasoningLevel
import io.legado.app.domain.model.AiTaskPresetConfig
import io.legado.app.domain.model.AiTaskType
import io.legado.app.domain.model.AiToolApprovalState
import io.legado.app.domain.model.AiToolCall
import io.legado.app.domain.model.AiToolDefinition
import io.legado.app.domain.model.AiToolResult
import io.legado.app.domain.model.AiChatRunState
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicInteger

class AiChatRunManagerTest {

    @Test
    fun `confirmed tool failure without text persists failed assistant message`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(listOf(toolDelta("call_1")))
        val tool = FakeAiToolGateway(failingIds = setOf("call_1"))
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val user = chat.allMessages.single { it.role == AiMessageRole.USER }
        val parts = AiMessagePartJson.decode(assistant.partsJson)
        val content = parts.filterIsInstance<AiMessagePart.Text>().joinToString("\n") { it.text }
        val toolPart = parts.filterIsInstance<AiMessagePart.Tool>().single()

        assertEquals(user.id, assistant.parentMessageId)
        assertTrue(content.contains("请求失败：boom"))
        assertEquals("工具执行失败：boom", toolPart.output)
        assertNotEquals(AiToolApprovalState.PENDING, toolPart.approvalState)
        assertEquals(0, text.generateCalls.get())

        val notice = manager.notices.value["chat"]?.single()
        assertEquals("boom", notice?.message)
        manager.acknowledgeNotice("chat", notice!!.id)
        assertTrue(manager.notices.value["chat"].isNullOrEmpty())
    }

    @Test
    fun `delete failure notice persists until acknowledged`() = runBlocking {
        val chat = FakeAiChatGateway().apply { deleteFailure = "delete failed" }
        val manager = newManager(chat, FakeAiTextGateway(emptyList()), FakeAiToolGateway())

        manager.deleteConversation("chat")

        val notice = withTimeout(5_000) {
            manager.notices.first { !it["chat"].isNullOrEmpty() }["chat"]!!.single()
        }
        assertEquals("delete failed", notice.message)

        manager.acknowledgeNotice("chat", notice.id)
        assertTrue(manager.notices.value["chat"].isNullOrEmpty())
    }

    @Test
    fun `delete failure promotes streaming draft to interrupted`() = runBlocking {
        val chat = FakeAiChatGateway().apply { deleteFailure = "delete failed" }
        val manager = newManager(chat, FakeAiTextGateway(emptyList()), FakeAiToolGateway())
        manager.awaitRecovery()
        chat.seedMessage(
            AiChatMessage(
                id = "user_1",
                conversationId = "chat",
                role = AiMessageRole.USER,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text("question"))),
                createdAt = 1L,
                isSelected = true
            )
        )
        chat.seedMessage(
            AiChatMessage(
                id = "draft_delete_fail",
                conversationId = "chat",
                role = AiMessageRole.ASSISTANT,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text("partial answer"))),
                createdAt = 2L,
                isSelected = false,
                parentMessageId = "user_1",
                status = AiMessageStatus.STREAMING.name
            )
        )

        manager.deleteConversation("chat")
        val notice = withTimeout(5_000) {
            manager.notices.first { !it["chat"].isNullOrEmpty() }["chat"]!!.single()
        }

        assertEquals("delete failed", notice.message)
        val recovered = chat.allMessages.single { it.id == "draft_delete_fail" }
        assertEquals(AiMessageStatus.INTERRUPTED.name, recovered.status)
        assertTrue(recovered.isSelected)
        val text = AiMessagePartJson.decode(recovered.partsJson)
            .filterIsInstance<AiMessagePart.Text>()
            .single()
            .text
        assertTrue(text.contains("partial answer"))
        assertTrue(text.contains("生成已中断"))
        assertTrue(chat.streamingMessages().isEmpty())
    }

    @Test
    fun `confirmed tool failure with partial text keeps text and appends reason`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(AiStreamEvent.Content("partial answer"), toolDelta("call_1"))
        )
        val tool = FakeAiToolGateway(failingIds = setOf("call_1"))
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val content = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Text>()
            .joinToString("\n") { it.text }

        assertTrue(content.contains("partial answer"))
        assertTrue(content.contains("请求失败：boom"))
    }

    @Test
    fun `confirmed tool failure preserves successful tool output and marks failed tool`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(
                toolDelta("call_ok", index = 0),
                toolDelta("call_bad", index = 1)
            )
        )
        val tool = FakeAiToolGateway(failingIds = setOf("call_bad"))
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val tools = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .associateBy { it.toolCallId }

        assertEquals("ok-result", tools.getValue("call_ok").output)
        assertEquals("工具执行失败：boom", tools.getValue("call_bad").output)
        assertTrue(tools.values.none { it.approvalState == AiToolApprovalState.PENDING })
    }

    @Test
    fun `stopping awaiting confirmation cancels without executing tool`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(AiStreamEvent.Content("partial answer"), toolDelta("call_1"))
        )
        val tool = FakeAiToolGateway()
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.stop("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(0, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val parts = AiMessagePartJson.decode(assistant.partsJson)
        val content = parts
            .filterIsInstance<AiMessagePart.Text>()
            .joinToString("\n") { it.text }
        val toolPart = parts.filterIsInstance<AiMessagePart.Tool>().single()
        assertTrue(content.contains("partial answer"))
        assertTrue(!content.contains("拒绝"))
        assertEquals(AiToolApprovalState.DENIED, toolPart.approvalState)
        assertTrue(toolPart.output.contains("未执行"))
    }

    @Test
    fun `stopping awaiting confirmation without text leaves no assistant message`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(listOf(toolDelta("call_1")))
        val tool = FakeAiToolGateway()
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.stop("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(0, tool.executeCalls.get())
        assertTrue(chat.allMessages.none { it.role == AiMessageRole.ASSISTANT })
    }

    @Test
    fun `streaming draft is hidden while active and replaced by completed message`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(AiStreamEvent.Content("hello")),
            300L
        )
        val manager = newManager(chat, text, FakeAiToolGateway()).apply {
            draftFlushIntervalMillis = 20L
        }

        manager.startNewMessage("chat", "question", AiReasoningLevel.AUTO, null)
        val draft = withTimeout(5_000) {
            var found: AiChatMessage? = null
            while (found == null) {
                found = chat.allMessages.firstOrNull {
                    it.role == AiMessageRole.ASSISTANT &&
                        it.status == AiMessageStatus.STREAMING.name &&
                        AiMessagePartJson.decode(it.partsJson).isNotEmpty()
                }
                if (found == null) delay(10)
            }
            found!!
        }

        assertTrue(!draft.isSelected)
        val selectedWhileStreaming = chat.getSelectedMessages("chat")
        assertTrue(selectedWhileStreaming.any { it.role == AiMessageRole.USER })
        assertTrue(selectedWhileStreaming.none { it.role == AiMessageRole.ASSISTANT })

        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        assertEquals(draft.id, assistant.id)
        assertEquals(AiMessageStatus.COMPLETED.name, assistant.status)
        assertTrue(assistant.isSelected)
        assertTrue(chat.streamingMessages().isEmpty())
    }

    @Test
    fun `startup recovery marks streaming draft interrupted and keeps partial parts`() = runBlocking {
        val chat = FakeAiChatGateway()
        chat.seedMessage(
            AiChatMessage(
                id = "user_1",
                conversationId = "chat",
                role = AiMessageRole.USER,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text("question"))),
                createdAt = 1L,
                isSelected = true
            )
        )
        chat.seedMessage(
            AiChatMessage(
                id = "old_assistant",
                conversationId = "chat",
                role = AiMessageRole.ASSISTANT,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text("old answer"))),
                createdAt = 2L,
                isSelected = true,
                parentMessageId = "user_1",
                status = AiMessageStatus.COMPLETED.name
            )
        )
        chat.seedMessage(
            AiChatMessage(
                id = "draft_1",
                conversationId = "chat",
                role = AiMessageRole.ASSISTANT,
                partsJson = AiMessagePartJson.encode(
                    listOf(
                        AiMessagePart.Text("partial answer"),
                        AiMessagePart.Reasoning("partial thinking"),
                        AiMessagePart.Tool(
                            toolCallId = "call_1",
                            toolName = "save_memory",
                            input = "{}",
                            approvalState = AiToolApprovalState.PENDING
                        )
                    )
                ),
                createdAt = 3L,
                isSelected = false,
                parentMessageId = "user_1",
                thinkingDuration = 4,
                status = AiMessageStatus.STREAMING.name
            )
        )
        chat.seedMessage(
            AiChatMessage(
                id = "orphan_draft",
                conversationId = "missing_chat",
                role = AiMessageRole.ASSISTANT,
                partsJson = "[]",
                createdAt = 4L,
                isSelected = false,
                parentMessageId = "missing_parent",
                status = AiMessageStatus.STREAMING.name
            )
        )
        val manager = newManager(chat, FakeAiTextGateway(emptyList()), FakeAiToolGateway())

        manager.awaitRecovery()

        assertTrue(chat.allMessages.none { it.id == "orphan_draft" })
        val recovered = chat.allMessages.single { it.id == "draft_1" }
        assertEquals(AiMessageStatus.INTERRUPTED.name, recovered.status)
        assertTrue(recovered.isSelected)
        assertEquals(1, recovered.branchIndex)
        assertEquals(4, recovered.thinkingDuration)
        assertTrue(chat.allMessages.single { it.id == "old_assistant" }.let { !it.isSelected })

        val parts = AiMessagePartJson.decode(recovered.partsJson)
        val text = parts.filterIsInstance<AiMessagePart.Text>().joinToString("\n") { it.text }
        assertTrue(text.contains("partial answer"))
        assertTrue(text.contains("生成已中断"))
        assertTrue(parts.filterIsInstance<AiMessagePart.Reasoning>().single().text == "partial thinking")
        val tool = parts.filterIsInstance<AiMessagePart.Tool>().single()
        assertEquals(AiToolApprovalState.DENIED, tool.approvalState)
        assertTrue(tool.output.contains("未执行"))
        assertTrue(chat.streamingMessages().isEmpty())
    }

    @Test
    fun `startup recovery turns empty streaming draft into interruption message`() = runBlocking {
        val chat = FakeAiChatGateway()
        chat.seedMessage(
            AiChatMessage(
                id = "user_1",
                conversationId = "chat",
                role = AiMessageRole.USER,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text("question"))),
                createdAt = 1L,
                isSelected = true
            )
        )
        chat.seedMessage(
            AiChatMessage(
                id = "empty_draft",
                conversationId = "chat",
                role = AiMessageRole.ASSISTANT,
                partsJson = "[]",
                createdAt = 2L,
                isSelected = false,
                parentMessageId = "user_1",
                status = AiMessageStatus.STREAMING.name
            )
        )
        val manager = newManager(chat, FakeAiTextGateway(emptyList()), FakeAiToolGateway())

        manager.awaitRecovery()

        val recovered = chat.allMessages.single { it.id == "empty_draft" }
        assertEquals(AiMessageStatus.INTERRUPTED.name, recovered.status)
        assertTrue(recovered.isSelected)
        val text = AiMessagePartJson.decode(recovered.partsJson)
            .filterIsInstance<AiMessagePart.Text>()
            .single()
            .text
        assertTrue(text.contains("生成已中断"))
    }

    @Test
    fun `successful tool execution without final text persists tool result`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(listOf(toolDelta("call_1")))
        val tool = FakeAiToolGateway()
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        assertEquals(AiMessageStatus.COMPLETED.name, assistant.status)
        assertTrue(assistant.isSelected)
        val toolPart = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .single()
        assertEquals("ok-result", toolPart.output)
        assertEquals(1, tool.executeCalls.get())
        assertTrue(manager.notices.value["chat"].isNullOrEmpty())
    }

    @Test
    fun `confirmed tool execution keeps generated title candidate`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_1")),
            followUpEvents = listOf(AiStreamEvent.Content("final answer"))
        )
        val tool = FakeAiToolGateway()
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }
        withTimeout(5_000) {
            chat.observeConversations().first { conversations ->
                conversations.any { it.id == "chat" && it.title == "title" }
            }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        assertEquals(AiMessageStatus.COMPLETED.name, assistant.status)
        assertTrue(
            AiMessagePartJson.decode(assistant.partsJson)
                .filterIsInstance<AiMessagePart.Text>()
                .single()
                .text
                .contains("final answer")
        )
    }

    @Test
    fun `failed final save promotes draft to visible interrupted message`() = runBlocking {
        val chat = FakeAiChatGateway().apply { saveFailure = "disk full" }
        val text = FakeAiTextGateway(listOf(AiStreamEvent.Content("hello")))
        val manager = newManager(chat, text, FakeAiToolGateway())

        manager.startNewMessage("chat", "question", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        assertEquals(AiMessageStatus.INTERRUPTED.name, assistant.status)
        assertTrue(assistant.isSelected)
        assertTrue(chat.getSelectedMessages("chat").any { it.role == AiMessageRole.ASSISTANT })
        val notice = manager.notices.value["chat"]?.single()
        assertTrue(notice?.message?.contains("消息保存失败") == true)
    }

    @Test
    fun `automatic tool execution with empty output is persisted`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_empty", name = "read_tool")),
            followUpEvents = emptyList()
        )
        val tool = FakeAiToolGateway(
            confirmTools = emptySet(),
            emptyResultIds = setOf("call_empty")
        )
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        assertEquals(AiMessageStatus.COMPLETED.name, assistant.status)
        val toolPart = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .single()
        assertEquals("", toolPart.output)
        assertEquals(AiToolApprovalState.AUTO, toolPart.approvalState)
        assertEquals(1, tool.executeCalls.get())
    }

    @Test
    fun `manual multi tool failure keeps successful result and marks rest not executed`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(
                toolDelta("call_ok", index = 0),
                toolDelta("call_bad", index = 1),
                toolDelta("call_skip", index = 2)
            )
        )
        val tool = FakeAiToolGateway(failingIds = setOf("call_bad"))
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val tools = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .associateBy { it.toolCallId }

        assertEquals("ok-result", tools.getValue("call_ok").output)
        assertTrue(tools.getValue("call_bad").output.contains("工具执行失败"))
        assertTrue(tools.getValue("call_skip").output.contains("未执行"))
        assertEquals(AiToolApprovalState.DENIED, tools.getValue("call_skip").approvalState)
        assertEquals(2, tool.executeCalls.get())
    }

    @Test
    fun `manual tool failure stops all remaining tools`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(
                toolDelta("call_fail", index = 0),
                toolDelta("call_skip_1", index = 1),
                toolDelta("call_skip_2", index = 2)
            )
        )
        val tool = FakeAiToolGateway(failingIds = setOf("call_fail"))
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        val awaiting = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.AwaitingToolConfirmation
            }["chat"]!!
        }
        manager.confirmTool("chat", awaiting.runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val tools = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .associateBy { it.toolCallId }

        assertTrue(tools.getValue("call_fail").output.contains("工具执行失败"))
        assertTrue(tools.getValue("call_skip_1").output.contains("未执行"))
        assertTrue(tools.getValue("call_skip_2").output.contains("未执行"))
        assertEquals(AiToolApprovalState.DENIED, tools.getValue("call_skip_1").approvalState)
        assertEquals(AiToolApprovalState.DENIED, tools.getValue("call_skip_2").approvalState)
        assertEquals(1, tool.executeCalls.get())
    }

    @Test
    fun `automatic tool failure stops remaining and leaves no pending tools`() = runBlocking {
        val chat = FakeAiChatGateway()
        val text = FakeAiTextGateway(
            listOf(
                toolDelta("call_ok", index = 0, name = "read_tool"),
                toolDelta("call_bad", index = 1, name = "read_tool"),
                toolDelta("call_skip", index = 2, name = "read_tool")
            )
        )
        val tool = FakeAiToolGateway(
            failingIds = setOf("call_bad"),
            confirmTools = emptySet()
        )
        val manager = newManager(chat, text, tool)

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val tools = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .associateBy { it.toolCallId }

        assertEquals("ok-result", tools.getValue("call_ok").output)
        assertTrue(tools.getValue("call_bad").output.contains("工具执行失败"))
        assertTrue(tools.getValue("call_skip").output.contains("未执行"))
        assertTrue(tools.values.none { it.approvalState == AiToolApprovalState.PENDING })
        assertEquals(2, tool.executeCalls.get())
    }

    @Test
    fun `tool pre execution checkpoint failure prevents execution`() = runBlocking {
        val chat = FakeAiChatGateway().apply { updateStreamingFailure = "db down" }
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_1", name = "read_tool"))
        )
        val tool = FakeAiToolGateway(confirmTools = emptySet())
        val manager = newManager(chat, text, tool).apply {
            draftFlushIntervalMillis = 10_000L
        }

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(0, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val parts = AiMessagePartJson.decode(assistant.partsJson)
        val toolPart = parts.filterIsInstance<AiMessagePart.Tool>().single()
        assertEquals(AiToolApprovalState.DENIED, toolPart.approvalState)
        assertTrue(toolPart.output.contains("未执行"))
        assertTrue(
            parts.filterIsInstance<AiMessagePart.Text>()
                .joinToString("\n") { it.text }
                .contains("db down")
        )
    }

    @Test
    fun `tool result checkpoint failure keeps result without re executing`() = runBlocking {
        val chat = FakeAiChatGateway().apply { updateStreamingFailOnCall = 2 }
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_1", name = "read_tool"))
        )
        val tool = FakeAiToolGateway(confirmTools = emptySet())
        val manager = newManager(chat, text, tool).apply {
            draftFlushIntervalMillis = 10_000L
        }

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(1, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val parts = AiMessagePartJson.decode(assistant.partsJson)
        val toolPart = parts.filterIsInstance<AiMessagePart.Tool>().single()
        assertEquals("ok-result", toolPart.output)
        assertEquals(AiToolApprovalState.AUTO, toolPart.approvalState)
        assertTrue(
            parts.filterIsInstance<AiMessagePart.Text>()
                .joinToString("\n") { it.text }
                .contains("checkpoint failed")
        )
    }

    @Test
    fun `final save and interrupted conversion failure retains run for retry`() = runBlocking {
        val chat = FakeAiChatGateway().apply {
            saveFailure = "disk full"
            markInterruptedFailure = "mark failed"
            updateStreamingFailure = "update failed"
        }
        val text = FakeAiTextGateway(listOf(AiStreamEvent.Content("hello")))
        val manager = newManager(chat, text, FakeAiToolGateway()).apply {
            persistenceRetryDelayMillis = 10L
        }

        manager.startNewMessage("chat", "question", AiReasoningLevel.AUTO, null)
        val failed = withTimeout(5_000) {
            manager.activeRuns.first { map ->
                map["chat"]?.state is AiChatRunState.PersistenceFailed
            }["chat"]!!
        }
        val state = failed.state as AiChatRunState.PersistenceFailed
        assertEquals("disk full", state.message)
        assertEquals(
            "hello",
            failed.parts.filterIsInstance<AiMessagePart.Text>().joinToString("\n") { it.text }
        )
        assertTrue(chat.getSelectedMessages("chat").none { it.role == AiMessageRole.ASSISTANT })

        chat.saveFailure = null
        chat.markInterruptedFailure = null
        chat.updateStreamingFailure = null
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single {
            it.role == AiMessageRole.ASSISTANT &&
                it.status == AiMessageStatus.COMPLETED.name
        }
        assertTrue(assistant.isSelected)
        assertTrue(
            AiMessagePartJson.decode(assistant.partsJson)
                .filterIsInstance<AiMessagePart.Text>()
                .joinToString("\n") { it.text }
                .contains("hello")
        )
    }

    @Test
    fun `startup recovery marks executing tool as unknown`() = runBlocking {
        val chat = FakeAiChatGateway()
        chat.seedMessage(
            AiChatMessage(
                id = "user_1",
                conversationId = "chat",
                role = AiMessageRole.USER,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text("question"))),
                createdAt = 1L,
                isSelected = true
            )
        )
        chat.seedMessage(
            AiChatMessage(
                id = "draft_executing",
                conversationId = "chat",
                role = AiMessageRole.ASSISTANT,
                partsJson = AiMessagePartJson.encode(
                    listOf(
                        AiMessagePart.Text("partial"),
                        AiMessagePart.Tool(
                            toolCallId = "call_1",
                            toolName = "save_memory",
                            input = "{}",
                            approvalState = AiToolApprovalState.APPROVED
                        )
                    )
                ),
                createdAt = 2L,
                isSelected = false,
                parentMessageId = "user_1",
                status = AiMessageStatus.STREAMING.name
            )
        )
        val manager = newManager(chat, FakeAiTextGateway(emptyList()), FakeAiToolGateway())

        manager.awaitRecovery()

        val recovered = chat.allMessages.single { it.id == "draft_executing" }
        assertEquals(AiMessageStatus.INTERRUPTED.name, recovered.status)
        val toolPart = AiMessagePartJson.decode(recovered.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .single()
        assertEquals(AiToolApprovalState.APPROVED, toolPart.approvalState)
        assertTrue(toolPart.output.contains("执行状态未知"))
    }

    @Test
    fun `strict checkpoint rejects zero row streaming update`() = runBlocking {
        val chat = FakeAiChatGateway().apply { updateStreamingZeroRows = true }
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_1", name = "read_tool"))
        )
        val tool = FakeAiToolGateway(confirmTools = emptySet())
        val manager = newManager(chat, text, tool).apply {
            draftFlushIntervalMillis = 10_000L
        }

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(0, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val parts = AiMessagePartJson.decode(assistant.partsJson)
        val toolPart = parts.filterIsInstance<AiMessagePart.Tool>().single()
        assertEquals(AiToolApprovalState.DENIED, toolPart.approvalState)
        assertTrue(toolPart.output.contains("未执行"))
        assertTrue(
            parts.filterIsInstance<AiMessagePart.Text>()
                .joinToString("\n") { it.text }
                .contains("Streaming draft is missing")
        )
    }

    @Test
    fun `canceling before tool execution records cancellation reason`() = runBlocking {
        val chat = FakeAiChatGateway()
        val updateStarted = CompletableDeferred<Unit>()
        chat.updateStreamingHook = {
            updateStarted.complete(Unit)
            awaitCancellation()
        }
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_1", name = "read_tool"))
        )
        val tool = FakeAiToolGateway(confirmTools = emptySet())
        val manager = newManager(chat, text, tool).apply {
            draftFlushIntervalMillis = 10_000L
        }

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) { updateStarted.await() }
        val runId = manager.activeRuns.value["chat"]!!.runId
        manager.stop("chat", runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(0, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val toolPart = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .single()
        assertEquals(AiToolApprovalState.DENIED, toolPart.approvalState)
        assertTrue(toolPart.output.contains("用户已停止"))
        assertTrue(!toolPart.output.contains("保存失败"))
    }

    @Test
    fun `canceling during tool execution records unknown execution state`() = runBlocking {
        val chat = FakeAiChatGateway()
        val toolStarted = CompletableDeferred<Unit>()
        val tool = FakeAiToolGateway(
            confirmTools = emptySet(),
            executeHook = {
                toolStarted.complete(Unit)
                awaitCancellation()
            }
        )
        val text = FakeAiTextGateway(
            events = listOf(toolDelta("call_1", name = "read_tool"))
        )
        val manager = newManager(chat, text, tool).apply {
            draftFlushIntervalMillis = 10_000L
        }

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) { toolStarted.await() }
        val runId = manager.activeRuns.value["chat"]!!.runId
        manager.stop("chat", runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(1, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val toolPart = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .single()
        assertEquals(AiToolApprovalState.APPROVED, toolPart.approvalState)
        assertTrue(toolPart.output.contains("执行状态未知"))
    }

    @Test
    fun `canceling after tool result keeps result and skips remaining tools`() = runBlocking {
        val chat = FakeAiChatGateway()
        val secondUpdateStarted = CompletableDeferred<Unit>()
        var updateCalls = 0
        chat.updateStreamingHook = {
            updateCalls++
            if (updateCalls == 2) {
                secondUpdateStarted.complete(Unit)
                awaitCancellation()
            }
        }
        val text = FakeAiTextGateway(
            listOf(
                toolDelta("call_done", index = 0, name = "read_tool"),
                toolDelta("call_skip", index = 1, name = "read_tool")
            )
        )
        val tool = FakeAiToolGateway(confirmTools = emptySet())
        val manager = newManager(chat, text, tool).apply {
            draftFlushIntervalMillis = 10_000L
        }

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) { secondUpdateStarted.await() }
        val runId = manager.activeRuns.value["chat"]!!.runId
        manager.stop("chat", runId)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        assertEquals(1, tool.executeCalls.get())
        val assistant = chat.allMessages.single { it.role == AiMessageRole.ASSISTANT }
        val tools = AiMessagePartJson.decode(assistant.partsJson)
            .filterIsInstance<AiMessagePart.Tool>()
            .associateBy { it.toolCallId }
        assertEquals("ok-result", tools.getValue("call_done").output)
        assertEquals(AiToolApprovalState.AUTO, tools.getValue("call_done").approvalState)
        assertEquals(AiToolApprovalState.DENIED, tools.getValue("call_skip").approvalState)
        assertTrue(tools.getValue("call_skip").output.contains("用户已停止"))
    }

    @Test
    fun `single draft recovery failure retries on next recovery`() = runBlocking {
        val chat = FakeAiChatGateway()
        val user = chat.saveMessage(
            conversationId = "chat",
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question")),
            parentMessageId = null,
            thinkingDuration = 0,
            messageId = "user_recovery"
        )
        chat.startStreamingMessage("chat", "draft_good", user.id)
        chat.startStreamingMessage("chat", "draft_bad", user.id)
        chat.markInterruptedFailureMessageId = "draft_bad"
        val manager = newManager(chat, FakeAiTextGateway(emptyList()), FakeAiToolGateway())

        manager.awaitRecovery()

        assertEquals(
            AiMessageStatus.INTERRUPTED.name,
            chat.allMessages.single { it.id == "draft_good" }.status
        )
        assertEquals(
            AiMessageStatus.STREAMING.name,
            chat.allMessages.single { it.id == "draft_bad" }.status
        )

        chat.markInterruptedFailureMessageId = null
        manager.awaitRecovery()

        val recovered = chat.allMessages.single { it.id == "draft_bad" }
        assertEquals(AiMessageStatus.INTERRUPTED.name, recovered.status)
        assertTrue(recovered.isSelected)
    }

    @Test
    fun `recovery failure blocks new request and retries after recovery recovers`() = runBlocking {
        val chat = FakeAiChatGateway().apply {
            getStreamingMessagesFailure = "db unavailable"
        }
        val text = FakeAiTextGateway(listOf(AiStreamEvent.Content("hello")))
        val manager = newManager(chat, text, FakeAiToolGateway())

        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }
        assertTrue(chat.allMessages.isEmpty())
        assertEquals("db unavailable", manager.notices.value["chat"]?.single()?.message)

        chat.getStreamingMessagesFailure = null
        manager.startNewMessage("chat", "hello", AiReasoningLevel.AUTO, null)
        withTimeout(5_000) {
            manager.activeRuns.first { "chat" !in it }
        }

        val assistant = chat.allMessages.single {
            it.role == AiMessageRole.ASSISTANT &&
                it.status == AiMessageStatus.COMPLETED.name
        }
        assertTrue(assistant.isSelected)
        assertEquals(1, chat.allMessages.count { it.role == AiMessageRole.USER })
    }

    @Test
    fun `empty tool output is paired with its tool call in next request`() = runBlocking {
        val useCase = AiChatGenerationUseCase(
            aiTextGateway = FakeAiTextGateway(emptyList()),
            aiToolGateway = FakeAiToolGateway(),
            aiProfileGateway = FakeAiProfileGateway(),
            aiChatGateway = FakeAiChatGateway(),
            aiMemoryGateway = FakeAiMemoryGateway()
        )
        val history = listOf(
            AiChatPromptMessage(
                role = AiMessageRole.USER,
                content = "question",
                parts = listOf(AiMessagePart.Text("question")),
                createdAt = 1L
            ),
            AiChatPromptMessage(
                role = AiMessageRole.ASSISTANT,
                content = "",
                parts = listOf(
                    AiMessagePart.Tool(
                        toolCallId = "call_empty",
                        toolName = "read_tool",
                        input = "{}",
                        output = "",
                        approvalState = AiToolApprovalState.AUTO
                    )
                ),
                createdAt = 2L
            )
        )

        val request = useCase.buildRequest("next", history, AiReasoningLevel.AUTO)
        val assistantCall = request.messages.single {
            it.role == AiMessageRole.ASSISTANT && it.toolCalls.isNotEmpty()
        }
        val toolResponse = request.messages.single { it.role == AiMessageRole.TOOL }
        assertEquals("call_empty", assistantCall.toolCalls.single().id)
        assertEquals("call_empty", toolResponse.toolCallId)
        assertEquals("", toolResponse.content)
    }

    @Test
    fun `tool trace accumulates chunks without using return values`() {
        val trace = ToolTraceBuilder()
        trace.beginResponse()
        trace.append(
            AiStreamEvent.ToolCallDelta(
                id = "call_1",
                index = 0,
                name = "read_tool",
                argumentsDelta = "{\"a\":",
                rawType = "tool_call"
            )
        )
        trace.append(
            AiStreamEvent.ToolCallDelta(
                id = null,
                index = 0,
                name = null,
                argumentsDelta = "1}",
                rawType = "tool_call"
            )
        )

        val part = trace.toParts().single()
        assertEquals("{\"a\":1}", part.input)
        assertEquals("read_tool", part.toolName)
    }

    private fun newManager(
        chat: FakeAiChatGateway,
        text: FakeAiTextGateway,
        tool: FakeAiToolGateway
    ): AiChatRunManager {
        val generationUseCase = AiChatGenerationUseCase(
            aiTextGateway = text,
            aiToolGateway = tool,
            aiProfileGateway = FakeAiProfileGateway(),
            aiChatGateway = chat,
            aiMemoryGateway = FakeAiMemoryGateway()
        )
        return AiChatRunManager(chat, generationUseCase).apply {
            nowMillis = { 1_000L }
        }
    }

    private fun toolDelta(
        id: String,
        index: Int = 0,
        name: String = "save_memory",
        arguments: String = "{}"
    ) = AiStreamEvent.ToolCallDelta(
        id = id,
        index = index,
        name = name,
        argumentsDelta = arguments,
        rawType = "tool_call"
    )

    private class FakeAiTextGateway(
        private val events: List<AiStreamEvent>,
        private val chunkDelayMillis: Long = 0L,
        private val followUpEvents: List<AiStreamEvent>? = null
    ) : AiTextGateway {
        val generateCalls = AtomicInteger(0)
        private val streamCalls = AtomicInteger(0)

        override suspend fun generate(request: AiGenerateRequest): Result<AiGenerateResponse> {
            generateCalls.incrementAndGet()
            return Result.success(AiGenerateResponse("title"))
        }

        override fun generateStream(request: AiGenerateRequest): Flow<AiStreamEvent> = flow {
            val selected = if (streamCalls.getAndIncrement() == 0) {
                events
            } else {
                followUpEvents ?: events
            }
            selected.forEach { event ->
                emit(event)
                if (chunkDelayMillis > 0L) delay(chunkDelayMillis)
            }
        }

        override suspend fun fetchModels(provider: AiProviderConfig): Result<List<AiAvailableModel>> =
            error("unused")
    }

    private class FakeAiToolGateway(
        private val failingIds: Set<String> = emptySet(),
        private val confirmTools: Set<String> = setOf("save_memory"),
        private val emptyResultIds: Set<String> = emptySet(),
        private val executeHook: (suspend () -> Unit)? = null
    ) : AiToolGateway {
        val executeCalls = AtomicInteger(0)

        override fun availableTools(): List<AiToolDefinition> = listOf(
            AiToolDefinition(
                name = "save_memory",
                description = "Save memory",
                inputSchema = emptyMap()
            )
        )

        override fun requiresConfirmation(toolName: String): Boolean = toolName in confirmTools

        override suspend fun execute(call: AiToolCall): AiToolResult {
            executeCalls.incrementAndGet()
            executeHook?.invoke()
            if (call.id in failingIds) error("boom")
            return AiToolResult(
                call.id,
                call.name,
                if (call.id in emptyResultIds) "" else "ok-result"
            )
        }
    }

    private class FakeAiChatGateway : AiChatGateway {
        private val conversations = mutableListOf(
            AiChatConversation(
                id = "chat",
                title = "New Chat",
                createdAt = 1L,
                updatedAt = 1L
            )
        )
        private val conversationsFlow = MutableStateFlow(conversations.toList())
        private val messages = mutableListOf<AiChatMessage>()
        private var nextId = 1
        private var nextCreatedAt = 10L
        var deleteFailure: String? = null
        var saveFailure: String? = null
        var markInterruptedFailure: String? = null
        var markInterruptedFailureMessageId: String? = null
        var updateStreamingFailure: String? = null
        var updateStreamingFailOnCall: Int? = null
        var updateStreamingZeroRows: Boolean = false
        var updateStreamingHook: (suspend () -> Unit)? = null
        var getStreamingMessagesFailure: String? = null
        private var updateStreamingCalls = 0

        val allMessages: List<AiChatMessage> get() = synchronized(this) { messages.toList() }

        override fun observeConversations(): Flow<List<AiChatConversation>> = conversationsFlow

        override fun observeMessages(conversationId: String): Flow<List<AiChatMessage>> =
            flowOf(
                allMessages.filter {
                    it.conversationId == conversationId &&
                        it.status != AiMessageStatus.STREAMING.name
                }
            )

        override fun observeSelectedMessages(conversationId: String): Flow<List<AiChatMessage>> =
            flowOf(
                allMessages.filter {
                    it.conversationId == conversationId &&
                        it.isSelected &&
                        it.status != AiMessageStatus.STREAMING.name
                }
            )

        override suspend fun getConversation(id: String): AiChatConversation? =
            synchronized(this) { conversations.firstOrNull { it.id == id } }

        override suspend fun getSelectedMessages(conversationId: String): List<AiChatMessage> =
            synchronized(this) {
                messages.filter {
                    it.conversationId == conversationId &&
                        it.isSelected &&
                        it.status != AiMessageStatus.STREAMING.name
                }.sortedBy { it.createdAt }
            }

        fun seedMessage(message: AiChatMessage) {
            synchronized(this) {
                replaceMessageLocked(message)
            }
        }

        override suspend fun getStreamingMessages(): List<AiChatMessage> {
            getStreamingMessagesFailure?.let { error(it) }
            return streamingMessages()
        }

        fun streamingMessages(): List<AiChatMessage> = synchronized(this) {
            messages.filter { it.status == AiMessageStatus.STREAMING.name }
        }

        override suspend fun createConversation(title: String): AiChatConversation =
            synchronized(this) {
                val now = nextCreatedAt++
                AiChatConversation(
                    id = "chat_${nextId++}",
                    title = title,
                    createdAt = now,
                    updatedAt = now
                ).also {
                    conversations += it
                    conversationsFlow.value = conversations.toList()
                }
            }

        override suspend fun saveMessage(
            conversationId: String,
            role: String,
            parts: List<AiMessagePart>,
            parentMessageId: String?,
            thinkingDuration: Int,
            messageId: String?
        ): AiChatMessage = synchronized(this) {
            saveFailure?.let { error(it) }
            val message = AiChatMessage(
                id = messageId ?: "message_${nextId++}",
                conversationId = conversationId,
                role = role,
                partsJson = AiMessagePartJson.encode(parts),
                createdAt = nextCreatedAt++,
                parentMessageId = parentMessageId,
                thinkingDuration = thinkingDuration,
                status = AiMessageStatus.COMPLETED.name
            )
            replaceMessageLocked(message)
            touchConversationLocked(conversationId, message.createdAt)
            message
        }

        override suspend fun saveRegeneratedMessage(
            conversationId: String,
            role: String,
            parts: List<AiMessagePart>,
            parentMessageId: String,
            thinkingDuration: Int,
            messageId: String?
        ): AiChatMessage = synchronized(this) {
            val siblings = messages.filter {
                it.parentMessageId == parentMessageId &&
                    it.status != AiMessageStatus.STREAMING.name
            }
            siblings.forEach { sibling ->
                replaceMessageLocked(sibling.copy(isSelected = false))
            }
            val message = AiChatMessage(
                id = messageId ?: "message_${nextId++}",
                conversationId = conversationId,
                role = role,
                partsJson = AiMessagePartJson.encode(parts),
                createdAt = nextCreatedAt++,
                branchIndex = siblings.size,
                parentMessageId = parentMessageId,
                thinkingDuration = thinkingDuration,
                status = AiMessageStatus.COMPLETED.name
            )
            replaceMessageLocked(message)
            touchConversationLocked(conversationId, message.createdAt)
            message
        }

        override suspend fun startSendStreamingTurn(
            conversationId: String,
            userContent: String,
            assistantMessageId: String
        ): AiChatMessage = synchronized(this) {
            val userCreatedAt = nextCreatedAt++
            val user = AiChatMessage(
                id = "message_${nextId++}",
                conversationId = conversationId,
                role = AiMessageRole.USER,
                partsJson = AiMessagePartJson.encode(listOf(AiMessagePart.Text(userContent))),
                createdAt = userCreatedAt,
                isSelected = true,
                status = AiMessageStatus.COMPLETED.name
            )
            val draft = AiChatMessage(
                id = assistantMessageId,
                conversationId = conversationId,
                role = AiMessageRole.ASSISTANT,
                partsJson = AiMessagePartJson.encode(emptyList()),
                createdAt = nextCreatedAt++,
                branchIndex = 0,
                isSelected = false,
                parentMessageId = user.id,
                thinkingDuration = 0,
                status = AiMessageStatus.STREAMING.name
            )
            replaceMessageLocked(user)
            replaceMessageLocked(draft)
            touchConversationLocked(conversationId, userCreatedAt)
            user
        }

        override suspend fun startStreamingMessage(
            conversationId: String,
            messageId: String,
            parentMessageId: String
        ) {
            synchronized(this) {
                val branchIndex = messages.count {
                    it.parentMessageId == parentMessageId &&
                        it.status != AiMessageStatus.STREAMING.name
                }
                replaceMessageLocked(
                    AiChatMessage(
                        id = messageId,
                        conversationId = conversationId,
                        role = AiMessageRole.ASSISTANT,
                        partsJson = AiMessagePartJson.encode(emptyList()),
                        createdAt = nextCreatedAt++,
                        branchIndex = branchIndex,
                        isSelected = false,
                        parentMessageId = parentMessageId,
                        thinkingDuration = 0,
                        status = AiMessageStatus.STREAMING.name
                    )
                )
            }
        }

        override suspend fun updateStreamingMessage(
            messageId: String,
            parts: List<AiMessagePart>,
            thinkingDuration: Int
        ): Boolean {
            updateStreamingHook?.invoke()
            return synchronized(this) {
                updateStreamingCalls++
                updateStreamingFailure?.let { error(it) }
                if (updateStreamingFailOnCall == updateStreamingCalls) {
                    error("checkpoint failed")
                }
                if (updateStreamingZeroRows) {
                    return@synchronized false
                }
                val index = messages.indexOfFirst {
                    it.id == messageId && it.status == AiMessageStatus.STREAMING.name
                }
                if (index >= 0) {
                    messages[index] = messages[index].copy(
                        partsJson = AiMessagePartJson.encode(parts),
                        thinkingDuration = thinkingDuration
                    )
                    true
                } else {
                    false
                }
            }
        }

        override suspend fun deleteStreamingMessage(messageId: String) {
            synchronized(this) {
                messages.removeAll {
                    it.id == messageId && it.status == AiMessageStatus.STREAMING.name
                }
            }
        }

        override suspend fun markStreamingMessageInterrupted(
            messageId: String,
            parentMessageId: String,
            parts: List<AiMessagePart>,
            thinkingDuration: Int
        ): Boolean {
            markInterruptedFailure?.let { error(it) }
            if (markInterruptedFailureMessageId == messageId) {
                error("mark interrupted failed")
            }
            return synchronized(this) {
                val index = messages.indexOfFirst {
                    it.id == messageId && it.status == AiMessageStatus.STREAMING.name
                }
                if (index < 0) {
                    false
                } else {
                    val siblings = messages.filter {
                        it.parentMessageId == parentMessageId &&
                            it.status != AiMessageStatus.STREAMING.name
                    }
                    siblings.forEach { sibling ->
                        replaceMessageLocked(sibling.copy(isSelected = false))
                    }
                    messages[index] = messages[index].copy(
                        partsJson = AiMessagePartJson.encode(parts),
                        thinkingDuration = thinkingDuration,
                        branchIndex = siblings.size,
                        isSelected = true,
                        status = AiMessageStatus.INTERRUPTED.name
                    )
                    true
                }
            }
        }

        override suspend fun selectBranch(messageId: String) = Unit

        override suspend fun getBranches(parentMessageId: String): List<AiChatMessage> =
            allMessages.filter {
                it.parentMessageId == parentMessageId &&
                    it.status != AiMessageStatus.STREAMING.name
            }

        override suspend fun getBranchCounts(conversationId: String): Map<String, Int> = synchronized(this) {
            messages.filter {
                it.conversationId == conversationId &&
                    it.parentMessageId != null &&
                    it.status != AiMessageStatus.STREAMING.name
            }.groupingBy { it.parentMessageId!! }.eachCount()
        }

        override suspend fun updateConversationTitle(conversationId: String, title: String) {
            synchronized(this) {
                val index = conversations.indexOfFirst { it.id == conversationId }
                if (index >= 0) {
                    conversations[index] = conversations[index].copy(title = title)
                    conversationsFlow.value = conversations.toList()
                }
            }
        }

        override suspend fun updateGeneratedConversationTitle(conversationId: String, title: String) {
            synchronized(this) {
                val index = conversations.indexOfFirst {
                    it.id == conversationId && it.title == "New Chat"
                }
                if (index >= 0) {
                    conversations[index] = conversations[index].copy(title = title)
                    conversationsFlow.value = conversations.toList()
                }
            }
        }

        override suspend fun updateReasoningLevel(conversationId: String, reasoningLevel: String) =
            Unit

        override suspend fun deleteConversation(conversationId: String) {
            synchronized(this) {
                deleteFailure?.let { error(it) }
                conversations.removeAll { it.id == conversationId }
                messages.removeAll { it.conversationId == conversationId }
                conversationsFlow.value = conversations.toList()
            }
        }

        private fun replaceMessageLocked(message: AiChatMessage) {
            val index = messages.indexOfFirst { it.id == message.id }
            if (index >= 0) {
                messages[index] = message
            } else {
                messages += message
            }
        }

        private fun touchConversationLocked(conversationId: String, updatedAt: Long) {
            val index = conversations.indexOfFirst { it.id == conversationId }
            if (index >= 0) {
                conversations[index] = conversations[index].copy(updatedAt = updatedAt)
                conversationsFlow.value = conversations.toList()
            }
        }
    }

    private class FakeAiProfileGateway : AiProfileGateway {
        private val provider = AiProviderConfig(
            id = "provider",
            name = "Provider",
            protocol = AiProtocol.OPENAI_CHAT_COMPLETIONS,
            baseUrl = "https://example.com",
            apiKey = ""
        )
        private val model = AiModelConfig(
            id = "model",
            provider = provider,
            displayName = "Model",
            modelId = "model"
        )
        private val preset = AiTaskPresetConfig(
            id = "chat",
            taskType = AiTaskType.CHAT,
            name = "Chat",
            model = model,
            promptTemplate = "Test prompt",
            params = AiGenerationParams()
        )

        override fun observeProviders(): Flow<List<AiProviderProfile>> = flowOf(emptyList())

        override fun observeModels(): Flow<List<AiModelProfile>> = flowOf(emptyList())

        override fun observePresets(): Flow<List<AiTaskPreset>> = flowOf(emptyList())

        override suspend fun getProvider(id: String): AiProviderProfile? = null

        override suspend fun getModel(id: String): AiModelProfile? = null

        override suspend fun getModelConfig(id: String) = model

        override suspend fun getTaskPreset(taskType: String): AiTaskPresetConfig? = preset

        override suspend fun getProviderApiKey(providerId: String): String = ""

        override suspend fun saveProvider(draft: AiProviderDraft): AiProviderProfile =
            error("unused")

        override suspend fun saveModel(draft: AiModelDraft): AiModelProfile = error("unused")

        override suspend fun importProviderModels(
            providerId: String,
            models: List<AiAvailableModel>
        ): List<AiModelProfile> = error("unused")

        override suspend fun setDefaultModel(modelProfileId: String): AiTaskPresetConfig =
            error("unused")

        override suspend fun saveDefaultChatProfile(draft: AiProfileDraft): AiTaskPresetConfig =
            error("unused")

        override suspend fun saveTaskPreset(
            taskType: String,
            promptTemplate: String,
            temperature: Float,
            maxOutputTokens: Int
        ): AiTaskPresetConfig = error("unused")

        override suspend fun deleteProvider(providerId: String) = error("unused")

        override suspend fun deleteModel(modelId: String) = error("unused")
    }

    private class FakeAiMemoryGateway : AiMemoryGateway {
        override fun observeByConversation(conversationId: String): Flow<List<AiMemory>> =
            flowOf(emptyList())

        override fun observeGlobal(): Flow<List<AiMemory>> = flowOf(emptyList())

        override suspend fun getByConversation(conversationId: String): List<AiMemory> =
            emptyList()

        override suspend fun getGlobal(): List<AiMemory> = emptyList()

        override suspend fun getForPrompt(conversationId: String): List<AiMemory> = emptyList()

        override suspend fun upsert(memory: AiMemory) = Unit

        override suspend fun delete(conversationId: String, key: String) = Unit

        override suspend fun deleteAllForConversation(conversationId: String) = Unit
    }
}

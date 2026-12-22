package io.legado.app.data.repository

import android.app.Application
import androidx.room.Room
import io.legado.app.data.AppDatabase
import io.legado.app.domain.model.AiMessagePart
import io.legado.app.domain.model.AiMessagePartJson
import io.legado.app.domain.model.AiMessageRole
import io.legado.app.domain.model.AiMessageStatus
import io.legado.app.domain.model.AiToolApprovalState
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(application = Application::class, sdk = [35])
class AiChatRepositoryTest {

    private lateinit var database: AppDatabase
    private lateinit var repository: AiChatRepository

    @Before
    fun setUp() {
        database = Room.inMemoryDatabaseBuilder(
            RuntimeEnvironment.getApplication(),
            AppDatabase::class.java
        ).build()
        repository = AiChatRepository(database.aiChatDao)
    }

    @After
    fun tearDown() {
        database.close()
    }

    @Test
    fun `start send turn atomically creates user message and streaming draft`() = runBlocking {
        val conversation = repository.createConversation()

        val user = repository.startSendStreamingTurn(
            conversationId = conversation.id,
            userContent = "question",
            assistantMessageId = "draft_send"
        )
        val draft = database.aiChatDao.getMessage("draft_send")!!

        assertEquals(AiMessageRole.USER, user.role)
        assertEquals(AiMessageStatus.COMPLETED.name, user.status)
        assertEquals(conversation.id, draft.conversationId)
        assertEquals(AiMessageRole.ASSISTANT, draft.role)
        assertEquals(AiMessageStatus.STREAMING.name, draft.status)
        assertFalse(draft.isSelected)
        assertEquals(user.id, draft.parentMessageId)
        assertEquals(listOf(user.id), repository.getSelectedMessages(conversation.id).map { it.id })
        assertEquals(listOf(user.id), repository.observeMessages(conversation.id).first().map { it.id })
    }

    @Test
    fun `generated title does not overwrite manual rename`() = runBlocking {
        val conversation = repository.createConversation()
        repository.updateGeneratedConversationTitle(conversation.id, "Generated")
        assertEquals("Generated", repository.getConversation(conversation.id)!!.title)

        repository.updateConversationTitle(conversation.id, "Manual")
        repository.updateGeneratedConversationTitle(conversation.id, "Generated Again")
        assertEquals("Manual", repository.getConversation(conversation.id)!!.title)
    }

    @Test
    fun `update streaming message reports missing and non streaming drafts`() = runBlocking {
        val conversation = repository.createConversation()
        assertFalse(
            repository.updateStreamingMessage(
                messageId = "missing",
                parts = listOf(AiMessagePart.Text("partial")),
                thinkingDuration = 1
            )
        )
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_update",
            parentMessageId = user.id
        )
        assertTrue(
            repository.updateStreamingMessage(
                messageId = "draft_update",
                parts = listOf(AiMessagePart.Text("partial")),
                thinkingDuration = 2
            )
        )
        assertTrue(
            repository.markStreamingMessageInterrupted(
                messageId = "draft_update",
                parentMessageId = user.id,
                parts = listOf(AiMessagePart.Text("interrupted")),
                thinkingDuration = 2
            )
        )
        assertFalse(
            repository.updateStreamingMessage(
                messageId = "draft_update",
                parts = listOf(AiMessagePart.Text("late")),
                thinkingDuration = 3
            )
        )
    }

    @Test
    fun `streaming draft stays out of selected messages branches and branch counts`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )

        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_1",
            parentMessageId = user.id
        )

        assertEquals(listOf(user.id), repository.getSelectedMessages(conversation.id).map { it.id })
        assertEquals(
            listOf(user.id),
            repository.observeSelectedMessages(conversation.id).first().map { it.id }
        )
        assertEquals(
            listOf(user.id),
            repository.observeMessages(conversation.id).first().map { it.id }
        )
        assertTrue(repository.getBranches(user.id).isEmpty())
        assertTrue(repository.getBranchCounts(conversation.id).isEmpty())

        val draft = repository.getStreamingMessages().single()
        assertEquals(AiMessageStatus.STREAMING.name, draft.status)
        assertFalse(draft.isSelected)

        repository.updateStreamingMessage(
            messageId = "draft_1",
            parts = listOf(AiMessagePart.Text("partial answer")),
            thinkingDuration = 3
        )
        val updated = repository.getStreamingMessages().single()
        assertEquals(3, updated.thinkingDuration)
        assertEquals(
            "partial answer",
            AiMessagePartJson.decode(updated.partsJson)
                .filterIsInstance<AiMessagePart.Text>()
                .single()
                .text
        )
    }

    @Test
    fun `regenerated streaming draft becomes selected branch on completion`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )
        val oldAssistant = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("old answer")),
            parentMessageId = user.id
        )

        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_regen",
            parentMessageId = user.id
        )
        assertEquals(1, repository.getStreamingMessages().single().branchIndex)

        repository.updateStreamingMessage(
            messageId = "draft_regen",
            parts = listOf(AiMessagePart.Text("partial regenerated")),
            thinkingDuration = 2
        )
        val finalMessage = repository.saveRegeneratedMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("final regenerated")),
            parentMessageId = user.id,
            thinkingDuration = 5,
            messageId = "draft_regen"
        )

        assertEquals("draft_regen", finalMessage.id)
        assertEquals(AiMessageStatus.COMPLETED.name, finalMessage.status)
        assertEquals(1, finalMessage.branchIndex)
        assertTrue(finalMessage.isSelected)
        assertTrue(repository.getStreamingMessages().isEmpty())

        val branches = repository.getBranches(user.id)
        assertEquals(2, branches.size)
        assertFalse(branches.single { it.id == oldAssistant.id }.isSelected)
        assertTrue(branches.single { it.id == "draft_regen" }.isSelected)

        val selected = repository.getSelectedMessages(conversation.id)
        assertTrue(selected.any { it.id == "draft_regen" })
        assertTrue(selected.none { it.id == oldAssistant.id })
    }

    @Test
    fun `interrupted draft is promoted to selected branch and old branch deselected`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )
        val oldAssistant = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("old answer")),
            parentMessageId = user.id
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_int",
            parentMessageId = user.id
        )
        repository.updateStreamingMessage(
            messageId = "draft_int",
            parts = listOf(
                AiMessagePart.Text("partial answer"),
                AiMessagePart.Tool(
                    toolCallId = "call_1",
                    toolName = "save_memory",
                    input = "{}",
                    approvalState = AiToolApprovalState.PENDING
                )
            ),
            thinkingDuration = 7
        )

        repository.markStreamingMessageInterrupted(
            messageId = "draft_int",
            parentMessageId = user.id,
            parts = listOf(
                AiMessagePart.Text("partial answer\n\n请求失败：生成已中断"),
                AiMessagePart.Tool(
                    toolCallId = "call_1",
                    toolName = "save_memory",
                    input = "{}",
                    output = "生成已中断，此工具调用未执行。",
                    approvalState = AiToolApprovalState.DENIED
                )
            ),
            thinkingDuration = 7
        )

        val recovered = database.aiChatDao.getMessage("draft_int")!!
        assertEquals(AiMessageStatus.INTERRUPTED.name, recovered.status)
        assertTrue(recovered.isSelected)
        assertEquals(1, recovered.branchIndex)
        assertEquals(7, recovered.thinkingDuration)
        assertFalse(database.aiChatDao.getMessage(oldAssistant.id)!!.isSelected)
        assertTrue(repository.getStreamingMessages().isEmpty())

        val selected = repository.getSelectedMessages(conversation.id)
        assertEquals(setOf(user.id, "draft_int"), selected.map { it.id }.toSet())
    }

    @Test
    fun `repeated regenerate save is idempotent and preserves branch index`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )
        repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("old answer")),
            parentMessageId = user.id
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_retry",
            parentMessageId = user.id
        )

        val first = repository.saveRegeneratedMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("first final")),
            parentMessageId = user.id,
            thinkingDuration = 1,
            messageId = "draft_retry"
        )
        val second = repository.saveRegeneratedMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("retried final")),
            parentMessageId = user.id,
            thinkingDuration = 2,
            messageId = "draft_retry"
        )

        assertEquals(1, first.branchIndex)
        assertEquals(1, second.branchIndex)
        val branches = repository.getBranches(user.id)
        assertEquals(listOf(0, 1), branches.map { it.branchIndex })
        assertEquals(1, branches.count { it.isSelected })
        assertEquals("draft_retry", branches.single { it.isSelected }.id)
        assertEquals(2, repository.getBranchCounts(conversation.id)[user.id])
    }

    @Test
    fun `branch switching keeps a single selected branch`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )
        val oldAssistant = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("old answer")),
            parentMessageId = user.id
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_new",
            parentMessageId = user.id
        )
        repository.saveRegeneratedMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("new answer")),
            parentMessageId = user.id,
            messageId = "draft_new"
        )

        repository.selectBranch(oldAssistant.id)
        assertEquals(
            listOf(oldAssistant.id),
            repository.getSelectedMessages(conversation.id)
                .filter { it.role == AiMessageRole.ASSISTANT }
                .map { it.id }
        )
        repository.selectBranch("draft_new")
        assertEquals(
            listOf("draft_new"),
            repository.getSelectedMessages(conversation.id)
                .filter { it.role == AiMessageRole.ASSISTANT }
                .map { it.id }
        )

        val firstSwitch = async { repository.selectBranch(oldAssistant.id) }
        val secondSwitch = async { repository.selectBranch("draft_new") }
        firstSwitch.await()
        secondSwitch.await()
        val branches = repository.getBranches(user.id)
        assertEquals(1, branches.count { it.isSelected })
        assertEquals(1, repository.getSelectedMessages(conversation.id)
            .count { it.role == AiMessageRole.ASSISTANT })
    }

    @Test
    fun `branch selection rejects streaming draft`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question")),
            parentMessageId = null,
            thinkingDuration = 0,
            messageId = null
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_select",
            parentMessageId = user.id
        )

        repository.selectBranch("draft_select")

        assertFalse(database.aiChatDao.getMessage("draft_select")!!.isSelected)
    }

    @Test
    fun `regenerated branch uses next index after existing maximum`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question")),
            parentMessageId = null,
            thinkingDuration = 0,
            messageId = null
        )
        repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("old answer")),
            parentMessageId = user.id,
            thinkingDuration = 0,
            messageId = null
        )
        val gap = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("gap answer")),
            parentMessageId = user.id,
            thinkingDuration = 0,
            messageId = "gap_branch"
        )
        database.aiChatDao.insertMessage(
            database.aiChatDao.getMessage(gap.id)!!.copy(branchIndex = 3, isSelected = false)
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_gap",
            parentMessageId = user.id
        )

        val saved = repository.saveRegeneratedMessage(
            conversationId = conversation.id,
            role = AiMessageRole.ASSISTANT,
            parts = listOf(AiMessagePart.Text("new answer")),
            parentMessageId = user.id,
            thinkingDuration = 0,
            messageId = "draft_gap"
        )

        assertEquals(4, saved.branchIndex)
    }

    @Test
    fun `deleting conversation removes streaming draft`() = runBlocking {
        val conversation = repository.createConversation()
        val user = repository.saveMessage(
            conversationId = conversation.id,
            role = AiMessageRole.USER,
            parts = listOf(AiMessagePart.Text("question"))
        )
        repository.startStreamingMessage(
            conversationId = conversation.id,
            messageId = "draft_delete",
            parentMessageId = user.id
        )
        assertEquals(1, repository.getStreamingMessages().size)

        repository.deleteConversation(conversation.id)

        assertTrue(repository.getStreamingMessages().isEmpty())
    }
}

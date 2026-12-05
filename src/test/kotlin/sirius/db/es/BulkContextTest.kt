/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package sirius.db.es

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.ExtendWith
import sirius.kernel.SiriusExtension
import sirius.kernel.di.std.Part
import sirius.kernel.health.HandledException

import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@ExtendWith(SiriusExtension::class)
class BulkContextTest {
    @Test
    fun `batch insert works`() {
        val bulkContext = elastic.batch()
        bulkContext.tryUpdate(BatchTestEntity().withValue(1))
        bulkContext.tryUpdate(BatchTestEntity().withValue(2))
        bulkContext.tryUpdate(BatchTestEntity().withValue(3))
        bulkContext.commit()
        elastic.refresh(BatchTestEntity::class.java)

        assertEquals(3, elastic.select(BatchTestEntity::class.java).count())
    }

    @Test
    fun `batch insert with routing works`() {
        val bulkContext = elastic.batch()
        elastic.select(RoutedBatchTestEntity::class.java).delete()
        bulkContext.tryUpdate(RoutedBatchTestEntity().withValue(1).withValue1(5))
        bulkContext.tryUpdate(RoutedBatchTestEntity().withValue(2).withValue1(5))
        bulkContext.tryUpdate(RoutedBatchTestEntity().withValue(3).withValue1(5))
        bulkContext.commit()
        elastic.refresh(RoutedBatchTestEntity::class.java)

        assertEquals(
            3,
            elastic.select(RoutedBatchTestEntity::class.java).routing("5").eq(RoutedBatchTestEntity.VALUE1, 5)
                .count()
        )
    }

    @Test
    fun `optimistic locking with batchcontext works`() {
        val bulkContext = elastic.batch()
        val modified = BatchTestEntity().withValue(100)
        elastic.update(modified)
        elastic.refresh(BatchTestEntity::class.java)
        val original = elastic.refreshOrFail(modified)
        elastic.update(modified.withValue(200))
        elastic.refresh(BatchTestEntity::class.java)
        bulkContext.tryUpdate(original.withValue(150))
        bulkContext.commit()
        elastic.refresh(BatchTestEntity::class.java)

        assertEquals(200, elastic.refreshOrFail(original).value)
    }

    @Test
    fun `overwriting with batchcontext works`() {
        val bulkContext = elastic.batch()
        val modified = BatchTestEntity().withValue(100)
        elastic.update(modified)
        elastic.refresh(BatchTestEntity::class.java)
        val original = elastic.refreshOrFail(modified)
        elastic.update(modified.withValue(200))
        elastic.refresh(BatchTestEntity::class.java)
        bulkContext.overwrite(original.withValue(150))
        bulkContext.commit()
        elastic.refresh(BatchTestEntity::class.java)

        assertEquals(150, elastic.refreshOrFail(original).value)
    }

    @Test
    fun `delete with batchcontext works`() {
        val bulkContext = elastic.batch()
        val batchTestEntity = BatchTestEntity().withValue(100)
        elastic.update(batchTestEntity)
        elastic.refresh(BatchTestEntity::class.java)
        bulkContext.tryDelete(batchTestEntity)
        bulkContext.commit()
        elastic.refresh(BatchTestEntity::class.java)

        assertNotNull(elastic.find(BatchTestEntity::class.java, batchTestEntity.id))
    }

    @Test
    fun `beforeSave in bulkContext works`() {
        val bulkContext = elastic.batch()
        val elasticTestEntity = ElasticTestEntity()
        elasticTestEntity.firstname = null

        assertThrows<HandledException> { bulkContext.tryUpdate(elasticTestEntity) }
    }

    @Test
    fun `getFailedIds() works`() {
        val bulkContext = elastic.batch()
        val batchTestEntity1 = BatchTestEntity().withValue(1)
        val batchTestEntity2 = BatchTestEntity().withValue(10)
        elastic.update(batchTestEntity1)
        val refreshed = elastic.refreshOrFail(batchTestEntity1)
        elastic.update(batchTestEntity1.withValue(2))
        val result = bulkContext.tryUpdate(refreshed.withValue(3)).tryUpdate(batchTestEntity2).commit()

        assertFalse { result.isSuccessful }
        assertEquals(1, result.failedIds.size)
        assertTrue { result.getFailedIds().contains(refreshed.id) }
    }

    @Test
    fun `exceeding the maximum request size commits queued commands first`() {
        val bulkContext = elastic.batch().withMaxRequestSize(100_000)
        elastic.select(LargeBatchTestEntity::class.java).delete()
        val payload = "x".repeat(40_000)

        bulkContext.tryUpdate(LargeBatchTestEntity().withPayload(payload))
        bulkContext.tryUpdate(LargeBatchTestEntity().withPayload(payload))
        // Both documents (~80 KB) still fit into a single request...
        assertEquals(4, bulkContext.countQueuedCommands())

        // ...but the third one does not, therefore the queue is committed first and only the new document remains.
        bulkContext.tryUpdate(LargeBatchTestEntity().withPayload(payload))
        assertEquals(2, bulkContext.countQueuedCommands())

        bulkContext.commit()
        // The size counter has been reset by the commit, so two more documents fit again without a pre-commit.
        bulkContext.tryUpdate(LargeBatchTestEntity().withPayload(payload))
        bulkContext.tryUpdate(LargeBatchTestEntity().withPayload(payload))
        assertEquals(4, bulkContext.countQueuedCommands())
        bulkContext.commit()
        elastic.refresh(LargeBatchTestEntity::class.java)

        assertEquals(5, elastic.select(LargeBatchTestEntity::class.java).count())
    }

    /**
     * Removes all [BatchTestEntity] documents left behind by a previous test.
     *
     * The index is refreshed first, as tests do not necessarily refresh after their last write. Without it, the delete
     * would see a stale index, i.e. outdated versions or missing documents, and fail with an optimistic lock conflict or
     * leave documents behind. The second refresh makes the deletion visible to the searches of the next test.
     */
    @BeforeEach
    fun removeBatchTestEntities() {
        elastic.refresh(BatchTestEntity::class.java)
        elastic.select(BatchTestEntity::class.java).where(Elastic.FILTERS.matchAll()).truncate()
        elastic.refresh(BatchTestEntity::class.java)
    }

    companion object {
        @Part
        private lateinit var elastic: Elastic

        @BeforeAll
        @JvmStatic
        fun setupSpec() {
            elastic.getReadyFuture().await(Duration.ofSeconds(60))
        }
    }
}

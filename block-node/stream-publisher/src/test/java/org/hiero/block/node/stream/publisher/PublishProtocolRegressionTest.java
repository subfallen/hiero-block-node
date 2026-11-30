// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hiero.block.node.stream.publisher.PublishApiUtility.endThisBlock;
import static org.hiero.block.node.stream.publisher.PublishApiUtility.sendHeaderOnly;

import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import org.assertj.core.api.SoftAssertions;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.PublishStreamResponse.EndOfStream.Code;
import org.hiero.block.api.PublishStreamResponse.ResponseOneOfType;
import org.hiero.block.internal.PublishStreamRequestUnparsed;
import org.hiero.block.node.app.fixtures.TestUtils;
import org.hiero.block.node.app.fixtures.async.BlockingExecutor;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.async.TestThreadPoolManager;
import org.hiero.block.node.app.fixtures.blocks.TestBlockBuilder;
import org.hiero.block.node.app.fixtures.pipeline.TestResponsePipeline;
import org.hiero.block.node.app.fixtures.plugintest.SimpleBlockRangeSet;
import org.hiero.block.node.app.fixtures.plugintest.SimpleInMemoryHistoricalBlockFacility;
import org.hiero.block.node.app.fixtures.plugintest.TestApplicationStateFacility;
import org.hiero.block.node.app.fixtures.plugintest.TestBlockMessagingFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.blockmessaging.BlockSource;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureInfo;
import org.hiero.block.node.spi.blockmessaging.VerificationNotification.FailureType;
import org.hiero.block.node.stream.publisher.LiveStreamPublisherManager.MetricsHolder;
import org.hiero.block.node.stream.publisher.fixtures.TestStreamPublisherManager;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Regression tests for two defects in [LiveStreamPublisherManager] that were first predicted by
/// a formal model of the publish protocol (labelled M1 and M3 there) and then reproduced here.
///
/// - M1: after a reset caused by a storage or verification failure, the manager forgot which
///   blocks it still needed. A later stored block was then acknowledged, which also acknowledged
///   the missing blocks, and they could no longer be supplied by any publisher.
/// - M3: a publisher re-sending a block at the Block Node's request was ended with a timeout as
///   soon as any later block completed.
///
/// The forwarder task is never started in these tests, so every step runs on the test thread.
/// Blocks that are streamed therefore stay in the manager's queues until a reset clears them.
@DisplayName("Publish protocol regression tests (M1, M3)")
class PublishProtocolRegressionTest {
    private TestThreadPoolManager<BlockingExecutor, ScheduledBlockingExecutor> threadPoolManager;
    private SimpleInMemoryHistoricalBlockFacility historicalBlockFacility;
    private TestApplicationStateFacility applicationState;
    private PublisherHandler.MetricsHolder handlerMetrics;
    private LiveStreamPublisherManager manager;

    private TestResponsePipeline<PublishStreamResponse> repliesA;
    private PublisherHandler publisherA;
    private TestResponsePipeline<PublishStreamResponse> repliesB;
    private PublisherHandler publisherB;

    @BeforeEach
    void setup() {
        historicalBlockFacility = new SimpleInMemoryHistoricalBlockFacility();
        applicationState = new TestApplicationStateFacility();
        threadPoolManager = new TestThreadPoolManager<>(
                new BlockingExecutor(new LinkedBlockingQueue<>()),
                new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
        final BlockNodeContext context = new BlockNodeContext(
                TestStreamPublisherManager.createTestConfiguration(),
                TestUtils.createMetrics(),
                null,
                new TestBlockMessagingFacility(),
                historicalBlockFacility,
                applicationState,
                null,
                threadPoolManager,
                null);
        historicalBlockFacility.init(context, null);
        final MetricRegistry registry = TestUtils.createMetrics();
        manager = new LiveStreamPublisherManager(context, MetricsHolder.createMetrics(registry), List.of());
        handlerMetrics = PublisherHandler.MetricsHolder.createMetrics(registry);
        repliesA = new TestResponsePipeline<>();
        publisherA = manager.addHandler(repliesA, handlerMetrics, "A");
        repliesB = new TestResponsePipeline<>();
        publisherB = manager.addHandler(repliesB, handlerMetrics, "B");
    }

    /// Stream a whole block, header through proof, and close it with `end_of_block`.
    private static void streamWholeBlock(final PublisherHandler handler, final long blockNumber) {
        handler.onNext(PublishStreamRequestUnparsed.newBuilder()
                .blockItems(
                        TestBlockBuilder.generateBlockWithNumber(blockNumber).asItemSetUnparsed())
                .build());
        endThisBlock(handler, blockNumber);
    }

    private static PersistedNotification stored(final long blockNumber, final BlockSource source) {
        return new PersistedNotification(blockNumber, true, 0, source);
    }

    private static PersistedNotification storageFailed(final long blockNumber) {
        return new PersistedNotification(blockNumber, false, 0, BlockSource.PUBLISHER);
    }

    private static VerificationNotification verificationFailed(final long blockNumber, final FailureType type) {
        return new VerificationNotification(
                false, FailureInfo.standard(type), blockNumber, null, null, BlockSource.PUBLISHER);
    }

    private static boolean isAckAtOrAbove(final PublishStreamResponse response, final long blockNumber) {
        return response.response().kind() == ResponseOneOfType.ACKNOWLEDGEMENT
                && response.acknowledgement().blockNumber() >= blockNumber;
    }

    private static boolean isEndOfStream(final PublishStreamResponse response, final Code code) {
        return response.response().kind() == ResponseOneOfType.END_STREAM
                && response.endStream().status() == code;
    }

    /// M1: blocks this node still needs must survive a reset.
    @Nested
    @DisplayName("M1: a reset must not forget missing blocks")
    class MissingBlockTests {

        /// Blocks 0 and 1 are both received. Storing block 0 fails, storing block 1 then succeeds
        /// (verification and storage treat each block on its own). The Block Node must not
        /// acknowledge block 1, because an acknowledgement covers every earlier block and block 0
        /// is not stored. It must also still accept block 0 from a publisher that reconnects.
        @Test
        @DisplayName("a storage failure for block N must not let block N+1 be acknowledged")
        void storageFailureMustNotAcknowledgePastTheMissingBlock() {
            streamWholeBlock(publisherA, 0L);
            streamWholeBlock(publisherA, 1L);
            // Storing block 0 fails. Every stream is ended with PERSISTENCE_FAILED.
            manager.handlePersisted(storageFailed(0L));
            assertThat(repliesA.getOnNextCalls()).anyMatch(r -> isEndOfStream(r, Code.PERSISTENCE_FAILED));
            threadPoolManager.scheduledExecutor().executeSerially();
            // A publisher reconnects.
            final TestResponsePipeline<PublishStreamResponse> repliesC = new TestResponsePipeline<>();
            final PublisherHandler publisherC = manager.addHandler(repliesC, handlerMetrics, "C");
            // Storing block 1, which was already on its way, succeeds.
            manager.handlePersisted(stored(1L, BlockSource.PUBLISHER));

            final SoftAssertions soft = new SoftAssertions();
            soft.assertThat(manager.getLatestBlockNumber())
                    .as("acknowledged block number must stay below the block that failed to store")
                    .isEqualTo(-1L);
            soft.assertThat(repliesC.getOnNextCalls())
                    .as("reconnected publisher must not be sent an acknowledgement covering block 0")
                    .noneMatch(r -> isAckAtOrAbove(r, 0L));
            soft.assertThat(manager.getNextUnstreamed())
                    .as("publishers are still expected to stream the missing block next")
                    .isEqualTo(0L);
            soft.assertThat(applicationState.nextExpectedBlock())
                    .as("the published next expected block is the missing block")
                    .isEqualTo(0L);
            // The reconnected publisher offers block 0 again.
            repliesC.clear();
            sendHeaderOnly(publisherC, 0L);
            soft.assertThat(repliesC.getOnNextCalls())
                    .as("block 0 is not stored, so its header must be accepted without any reply")
                    .isEmpty();
            soft.assertThat(manager.getNextUnstreamed())
                    .as("accepting block 0 moves the next unstreamed block to 1")
                    .isEqualTo(1L);
            soft.assertAll();
        }

        /// Once the missing block is stored, by any source, acknowledgements resume and the
        /// next unstreamed block moves on.
        @Test
        @DisplayName("storing the missing block lifts the hold on acknowledgements")
        void storingTheMissingBlockResumesAcknowledgements() {
            streamWholeBlock(publisherA, 0L);
            streamWholeBlock(publisherA, 1L);
            manager.handlePersisted(storageFailed(0L));
            manager.handlePersisted(stored(1L, BlockSource.PUBLISHER));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(-1L);
            final TestResponsePipeline<PublishStreamResponse> repliesC = new TestResponsePipeline<>();
            manager.addHandler(repliesC, handlerMetrics, "C");

            manager.handlePersisted(stored(0L, BlockSource.BACKFILL));
            assertThat(manager.getLatestBlockNumber())
                    .as("block 0 is acknowledged once stored")
                    .isEqualTo(0L);
            manager.handlePersisted(stored(2L, BlockSource.BACKFILL));
            assertThat(manager.getLatestBlockNumber())
                    .as("later blocks are acknowledged again")
                    .isEqualTo(2L);
            assertThat(repliesC.getOnNextCalls()).anyMatch(r -> isAckAtOrAbove(r, 2L));
            assertThat(manager.getNextUnstreamed()).isEqualTo(3L);
        }

        /// A second storage plugin can report a failure for a block the node already holds.
        /// That block is not missing and must not hold back anything.
        @Test
        @DisplayName("a failure for a block that is already stored holds back nothing")
        void failureForStoredBlockHoldsBackNothing() {
            manager.handlePersisted(stored(0L, BlockSource.PUBLISHER));
            manager.handlePersisted(storageFailed(0L));
            manager.handlePersisted(stored(1L, BlockSource.PUBLISHER));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(1L);
        }

        /// Some storage plugins report one success for a run of blocks. A missing block inside
        /// such a run never gets its own notification, so the stored block set is consulted.
        @Test
        @DisplayName("a missing block reported available by storage holds back nothing")
        void missingBlockReportedAvailableHoldsBackNothing() {
            manager.handlePersisted(storageFailed(0L));
            manager.handlePersisted(stored(3L, BlockSource.PUBLISHER));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(-1L);
            final SimpleBlockRangeSet available = new SimpleBlockRangeSet();
            available.add(0L, 7L);
            historicalBlockFacility.setTemporaryAvailableBlocks(available);
            manager.handlePersisted(stored(7L, BlockSource.PUBLISHER));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(7L);
        }

        /// When several blocks are missing, publishers restart at the lowest of them, whatever
        /// order the failures arrive in.
        @Test
        @DisplayName("publishers restart at the lowest missing block")
        void restartIsAtTheLowestMissingBlock() {
            manager.handlePersisted(storageFailed(5L));
            assertThat(manager.getNextUnstreamed()).isEqualTo(5L);
            manager.handlePersisted(storageFailed(3L));
            assertThat(manager.getNextUnstreamed()).isEqualTo(3L);
            manager.handlePersisted(storageFailed(7L));
            assertThat(manager.getNextUnstreamed()).isEqualTo(3L);
            assertThat(applicationState.nextExpectedBlock()).isEqualTo(3L);
        }

        /// A missing block that falls further behind a stored block than the stale-resend buffer
        /// is left to backfill and stops holding back acknowledgements.
        @Test
        @DisplayName("a missing block far behind a stored block is left to backfill")
        void missingBlockFarBehindIsLeftToBackfill() {
            manager.handlePersisted(storageFailed(0L));
            final long farAhead = manager.configuration().staleResendPruneBuffer() + 1L;
            manager.handlePersisted(stored(farAhead, BlockSource.BACKFILL));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(farAhead);
            assertThat(manager.getNextUnstreamed()).isEqualTo(farAhead + 1L);
        }

        /// A verification failure that this node cannot recover from also resets all tracking.
        /// The block that failed is just as missing as one that failed to store.
        @Test
        @DisplayName("a verification failure that ends all streams must not let later blocks be acknowledged")
        void verificationResetMustNotAcknowledgePastTheMissingBlock() {
            streamWholeBlock(publisherA, 0L);
            streamWholeBlock(publisherA, 1L);
            manager.handleVerification(verificationFailed(0L, FailureType.UNKNOWN_ERROR));
            assertThat(repliesA.getOnNextCalls()).anyMatch(r -> isEndOfStream(r, Code.ERROR));
            manager.handlePersisted(stored(1L, BlockSource.PUBLISHER));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(-1L);
            assertThat(manager.getNextUnstreamed()).isEqualTo(0L);
        }

        /// Block 0 is waiting to be re-sent when a failure for block 2 resets all tracking. The
        /// reset must not drop block 0: publishers restart there, and block 1 is not acknowledged
        /// when it is stored.
        @Test
        @DisplayName("a block awaiting resend survives a reset caused by a later block")
        void blockAwaitingResendSurvivesReset() {
            streamWholeBlock(publisherA, 0L);
            streamWholeBlock(publisherA, 1L);
            streamWholeBlock(publisherA, 2L);
            // CANCELLED schedules a resend of block 0 and leaves the streams open.
            manager.handleVerification(verificationFailed(0L, FailureType.CANCELLED));
            manager.handlePersisted(storageFailed(2L));
            assertThat(manager.getNextUnstreamed())
                    .as("restart at block 0, not at the block whose storage failed")
                    .isEqualTo(0L);
            manager.handlePersisted(stored(1L, BlockSource.PUBLISHER));
            assertThat(manager.getLatestBlockNumber()).isEqualTo(-1L);
            // A reconnected publisher can supply block 0.
            final TestResponsePipeline<PublishStreamResponse> repliesC = new TestResponsePipeline<>();
            final PublisherHandler publisherC = manager.addHandler(repliesC, handlerMetrics, "C");
            sendHeaderOnly(publisherC, 0L);
            assertThat(repliesC.getOnNextCalls()).isEmpty();
        }
    }

    /// M3: the allowance for a requested resend is measured from the moment it starts.
    @Nested
    @DisplayName("M3: a requested resend gets a fair allowance")
    class ResendAllowanceTests {

        /// Publisher A stalls on block 0, publisher B streams blocks 1 to 4, which trips stall
        /// detection and hands block 0 to B as a resend. While B is sending block 0, a third
        /// publisher completes block 5. B started the resend a moment ago and must not be ended
        /// for it.
        @Test
        @DisplayName("a publisher that just started a requested resend is not timed out by the next completion")
        void resendHolderMustNotBeEvictedByFirstLaterCompletion() {
            sendHeaderOnly(publisherA, 0L);
            for (long block = 1L; block <= 4L; block++) {
                streamWholeBlock(publisherB, block);
            }
            // Stall detection ended A and asked B to resend block 0.
            assertThat(repliesA.getOnNextCalls()).anyMatch(r -> isEndOfStream(r, Code.TIMEOUT));
            assertThat(repliesB.getOnNextCalls())
                    .anyMatch(r -> r.response().kind() == ResponseOneOfType.RESEND_BLOCK
                            && r.resendBlock().blockNumber() == 0L);
            // B begins the resend it was asked for.
            repliesB.clear();
            sendHeaderOnly(publisherB, 0L);
            assertThat(repliesB.getOnNextCalls())
                    .as("the resend header is accepted")
                    .isEmpty();
            // Another publisher completes the next live blocks while B is still sending block 0.
            // The resend started at live tip 4, so blocks 5, 6 and 7 are within the allowance.
            final TestResponsePipeline<PublishStreamResponse> repliesC = new TestResponsePipeline<>();
            final PublisherHandler publisherC = manager.addHandler(repliesC, handlerMetrics, "C");
            for (long block = 5L; block <= 7L; block++) {
                streamWholeBlock(publisherC, block);
                assertThat(repliesB.getOnNextCalls())
                        .as("B must keep its stream when block %d completes", block)
                        .noneMatch(r -> r.response().kind() == ResponseOneOfType.END_STREAM);
            }
            // Block 8 is past the allowance: a resend that is still unfinished is reclaimed.
            streamWholeBlock(publisherC, 8L);
            threadPoolManager.scheduledExecutor().executeSerially();
            assertThat(repliesB.getOnNextCalls())
                    .as("a resend still unfinished past the allowance is reclaimed")
                    .anyMatch(r -> isEndOfStream(r, Code.TIMEOUT));
        }

        /// The same sequence, except B finishes the resend before the next block completes.
        @Test
        @DisplayName("a resend finished before the next completion is left alone")
        void resendFinishedBeforeNextCompletionIsLeftAlone() {
            sendHeaderOnly(publisherA, 0L);
            for (long block = 1L; block <= 4L; block++) {
                streamWholeBlock(publisherB, block);
            }
            repliesB.clear();
            streamWholeBlock(publisherB, 0L);
            final TestResponsePipeline<PublishStreamResponse> repliesC = new TestResponsePipeline<>();
            final PublisherHandler publisherC = manager.addHandler(repliesC, handlerMetrics, "C");
            for (long block = 5L; block <= 9L; block++) {
                streamWholeBlock(publisherC, block);
            }
            threadPoolManager.scheduledExecutor().executeSerially();

            assertThat(repliesB.getOnNextCalls()).noneMatch(r -> r.response().kind() == ResponseOneOfType.END_STREAM);
        }
    }
}

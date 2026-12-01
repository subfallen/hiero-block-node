// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.hiero.block.api.PublishStreamResponse;
import org.hiero.block.api.PublishStreamResponse.BlockAcknowledgement;
import org.hiero.block.api.PublishStreamResponse.EndOfStream;
import org.hiero.block.api.PublishStreamResponse.EndOfStream.Code;
import org.hiero.block.api.PublishStreamResponse.ResendBlock;
import org.hiero.block.api.PublishStreamResponse.SkipBlock;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ReplayReport;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ViolationKind;
import org.hiero.block.node.stream.publisher.PublishItfTrace.Step;
import org.hiero.block.node.stream.publisher.PublishItfTrace.TraceMetadata;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/// Pilot JUnit 5 replay suite for the `publishBlockStream` Quint model
/// (issue `hiero-ledger/hiero-block-node#4156`).
///
/// This test suite runs completely offline without Quint by loading committed ITF JSON traces
/// under `src/test/resources/publish-model/traces/` and replaying them through the real
/// [LiveStreamPublisherManager] and [PublisherHandler]s against the independent
/// [PublishContractChecker].
///
/// When `-DpublishModel.traceDir=<dir>` is provided (for example from `formal-model/run-pilot.sh`
/// or the CI workflow), freshly generated Quint traces in that directory are also replayed.
@DisplayName("Publish protocol Quint model replay pilot (#4156)")
class PublishModelReplayTest {

    private static final Map<String, TraceMetadata> MANIFEST = PublishItfTrace.loadManifestFromClasspath();

    private static PublishItfTrace loadTrace(final String fileName) {
        final TraceMetadata meta = MANIFEST.get(fileName);
        assertThat(meta).as("manifest entry must exist for trace %s", fileName).isNotNull();
        return PublishItfTrace.loadFromClasspath(fileName, meta);
    }

    private static PublishStreamResponse ackResponse(final long blockNumber) {
        return PublishStreamResponse.newBuilder()
                .acknowledgement(BlockAcknowledgement.newBuilder()
                        .blockNumber(blockNumber)
                        .build())
                .build();
    }

    private static PublishStreamResponse skipResponse(final long blockNumber) {
        return PublishStreamResponse.newBuilder()
                .skipBlock(SkipBlock.newBuilder().blockNumber(blockNumber).build())
                .build();
    }

    private static PublishStreamResponse resendResponse(final long blockNumber) {
        return PublishStreamResponse.newBuilder()
                .resendBlock(ResendBlock.newBuilder().blockNumber(blockNumber).build())
                .build();
    }

    private static PublishStreamResponse endOfStreamResponse(final Code code, final long block, final long proximate) {
        return PublishStreamResponse.newBuilder()
                .endStream(EndOfStream.newBuilder()
                        .status(code)
                        .blockNumber(block)
                        .proximateBlockNumber(proximate)
                        .build())
                .build();
    }

    // =========================================================================
    // 1. Independent Contract Checker Negative & Positive Self-Tests
    // =========================================================================

    @Nested
    @DisplayName("Independent contract checker self-tests")
    class ContractCheckerSelfTests {

        @Test
        @DisplayName("accepts a clean recording where covering ACK follows verification and storage")
        void acceptsCleanRecordingWithCoveringAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-clean", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(9L)));

            final ReplayReport report = checker.finish(true, true);
            assertThat(report.passed()).as(report.formatReport()).isTrue();
        }

        @Test
        @DisplayName("rejects an early ACK emitted before block 9 is stored")
        void rejectsSyntheticEarlyAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-early-ack", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordHeaderOffered(0L, 10L, true);
            checker.recordBlockCompleted(0L, 10L);
            checker.recordVerified(9L);
            checker.recordVerified(10L);
            // Block 10 stored, block 9 NOT stored!
            checker.recordStored(10L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(10L)));

            final ReplayReport report = checker.finish(true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.EARLY_ACK))
                    .as(report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("BlockAcknowledgement(10)");
        }

        @Test
        @DisplayName("rejects a recording with the required covering ACK removed")
        void rejectsRecordingWithRequiredAckRemoved() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-missing-ack", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            // Required BlockAcknowledgement(9) omitted!

            final ReplayReport report = checker.finish(true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.MISSING_REQUIRED_ACK))
                    .as(report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply())
                    .contains("missing BlockAcknowledgement(>=9)");
        }

        @Test
        @DisplayName("rejects a ResendBlock for an already-acknowledged block")
        void rejectsResendOfAlreadyAcknowledgedBlock() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-resend-acked", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(9L)));
            checker.inspectReplies(2, 0L, List.of(resendResponse(9L)));

            final ReplayReport report = checker.finish(true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.RESEND_OF_ACKNOWLEDGED_BLOCK))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects an unsettled SkipBlock on a healthy connected publisher")
        void rejectsUnsettledSkipOnHealthyConnection() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-unsettled-skip", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubB");
            checker.recordHeaderOffered(0L, 9L, false);
            checker.inspectReplies(1, 0L, List.of(skipResponse(9L)));

            final ReplayReport report = checker.finish(true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.UNSETTLED_SKIP))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects any reply emitted after EndOfStream on the same connection")
        void rejectsResponseAfterEndOfStream() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-after-eos", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordHeaderOffered(0L, 9L, true);
            checker.recordBlockCompleted(0L, 9L);
            checker.inspectReplies(1, 0L, List.of(endOfStreamResponse(Code.BAD_BLOCK_PROOF, 8L, 9L)));
            checker.recordVerified(9L);
            checker.recordStored(9L);
            checker.inspectReplies(2, 0L, List.of(ackResponse(9L)));

            final ReplayReport report = checker.finish(false, false);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.RESPONSE_AFTER_END_OF_STREAM))
                    .as(report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("rejects a non-monotonic ACK on the same stream")
        void rejectsNonMonotonicAck() {
            final PublishContractChecker checker =
                    new PublishContractChecker(TraceMetadata.handwritten("self-non-mono", 8L, 10L, 3));
            checker.recordPublisherConnected(0L, "pubA");
            checker.recordVerified(9L);
            checker.recordVerified(10L);
            checker.recordStored(9L);
            checker.recordStored(10L);
            checker.inspectReplies(1, 0L, List.of(ackResponse(10L), ackResponse(9L)));

            final ReplayReport report = checker.finish(true, true);
            assertThat(report.passed()).isFalse();
            assertThat(report.hasViolation(ViolationKind.NON_MONOTONIC_ACK))
                    .as(report.formatReport())
                    .isTrue();
        }
    }

    // =========================================================================
    // 2. Clean & Multi-Publisher Replay Scenarios (Acceptance Criteria 1 & 2)
    // =========================================================================

    @Nested
    @DisplayName("Clean and multi-publisher model-generated trace replays")
    class CleanAndMultiPublisherReplayTests {

        @Test
        @DisplayName("clean single-publisher Quint trace receives covering ACK after verify + store + drain")
        void cleanSinglePublisherReceivesCoveringAck() {
            final PublishItfTrace trace = loadTrace("clean_1pub.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA"));

            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.storedBlocks()).contains(9L, 10L);
            assertThat(report.verifiedBlocks()).contains(9L, 10L);
        }

        @Test
        @DisplayName("two-publisher Quint trace reaches SkipBlock and settles with covering ACK")
        void twoPublisherSkipAndAckSettle() {
            final PublishItfTrace trace = loadTrace("clean_2pub_skip_settle.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"));

            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip())
                    .as("scenario must actually reach SkipBlock: %s", report.formatReport())
                    .isTrue();
            assertThat(report.storedBlocks()).contains(9L, 10L);
        }

        @Test
        @DisplayName("two-publisher Quint trace with split suppliers for blocks 9 and 10 settles cleanly")
        void twoPublisherSplitSuppliersGeneratedOrder() {
            final PublishItfTrace trace = loadTrace("clean_2pub_split_suppliers.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"));

            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).as(report.formatReport()).isTrue();
            assertThat(report.latestSuppliers().get(9L))
                    .as("blocks 9 and 10 supplied by distinct publishers")
                    .isNotEqualTo(report.latestSuppliers().get(10L));
        }

        @Test
        @DisplayName("two-publisher Quint trace reaches SkipBlock -> stall -> ResendBlock and settles cleanly")
        void twoPublisherSkipStallResendAndSettle() {
            final PublishItfTrace trace = loadTrace("clean_2pub_skip_resend_settle.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"));

            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).as(report.formatReport()).isTrue();
            assertThat(report.reachedResend()).as(report.formatReport()).isTrue();
            assertThat(report.storedBlocks()).contains(9L, 10L, 11L, 12L, 13L, 14L);
        }

        @ParameterizedTest(name = "winner of block 9 = {0}, winner of block 10 = {1}")
        @CsvSource({"pubA, pubB", "pubB, pubA"})
        @DisplayName("blocks 9 and 10 design-doc race allows either publisher to win and settles cleanly")
        void designDocBlocks9And10EitherPublisherMayWin(final String winner9, final String winner10) {
            // Matches publish-block-stream.md: winner10 skips 9 and finishes 10 BEFORE winner9 finishes 9.
            final PublishItfTrace trace = new PublishItfTrace(
                    TraceMetadata.handwritten("blocks-9-10-" + winner9 + "-vs-" + winner10, 8L, 10L, 3),
                    List.of(
                            Step.sendHeader(1, winner9, 9L),
                            Step.sendHeader(2, winner10, 9L), // gets SkipBlock(9)
                            Step.sendHeader(3, winner10, 10L),
                            Step.sendEnd(4, winner10, 10L), // 10 completes before 9 finishes!
                            Step.sendEnd(5, winner9, 9L),
                            Step.forward(6, 9L),
                            Step.forward(7, 10L),
                            Step.verifyOk(8, 9L),
                            Step.verifyOk(9, 10L),
                            Step.persistOk(10, 9L),
                            Step.persistOk(11, 10L)));

            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"));
            assertThat(report.passed()).as(report.formatReport()).isTrue();
            assertThat(report.reachedSkip()).as(report.formatReport()).isTrue();
            assertThat(report.latestSuppliers().get(9L))
                    .isNotEqualTo(report.latestSuppliers().get(10L));
        }
    }

    // =========================================================================
    // 3. Discovered Defects on `main` (PR #1 M1 & M3 + Four Additional Defects)
    // =========================================================================

    @Nested
    @DisplayName("Defects discovered against LiveStreamPublisherManager on main")
    class DiscoveredDefectsOnMainTests {

        @Test
        @DisplayName("D1 (PR #1 / M1): persistence failure reset forgets block 9 and later ACKs block 10")
        void d1_persistenceFailureResetCausesEarlyAck() {
            final PublishItfTrace trace = loadTrace("defect_d1_persist_fail_early_ack.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);

            assertThat(report.hasViolation(ViolationKind.EARLY_ACK))
                    .as("Expected independent checker to catch EARLY_ACK on main:\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.storedBlocks()).doesNotContain(9L).contains(10L);
            assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("BlockAcknowledgement(10)");
        }

        @Test
        @DisplayName("D1b (PR #1 / M1): verification END_ALL reset forgets pending resend block 9 and later ACKs 10")
        void d1b_verificationEndAllResetCausesEarlyAck() {
            final PublishItfTrace trace = new PublishItfTrace(
                    TraceMetadata.handwritten("defect-d1b-verify-endall", 8L, 11L, 3),
                    List.of(
                            Step.sendHeader(1, "pubA", 9L),
                            Step.sendEnd(2, "pubA", 9L),
                            Step.sendHeader(3, "pubA", 10L),
                            Step.sendEnd(4, "pubA", 10L),
                            Step.sendHeader(5, "pubA", 11L),
                            Step.sendEnd(6, "pubA", 11L),
                            Step.forward(7, 9L),
                            Step.forward(8, 10L),
                            Step.forward(9, 11L),
                            Step.verifyFail(10, 9L, "verifyCancelled"), // schedules resend for 9
                            Step.verifyFail(11, 11L, "verifyEndAll"), // reset clears blocksToResend!
                            Step.drainScheduled(12),
                            Step.connect(13, "pubA"),
                            Step.persistOk(14, 10L))); // 10 acknowledged while 9 is missing!

            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA"), false, false);
            assertThat(report.hasViolation(ViolationKind.EARLY_ACK))
                    .as("Expected EARLY_ACK after verification END_ALL reset:\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.storedBlocks()).doesNotContain(9L).contains(10L);
        }

        @Test
        @DisplayName("D2 (PR #1 / M3): resend holder evicted with TIMEOUT on first later completion")
        void d2_resendHolderEvictedPrematurely() {
            final PublishItfTrace trace = loadTrace("defect_d2_premature_resend_timeout.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);

            assertThat(report.hasViolation(ViolationKind.PREMATURE_RESEND_TIMEOUT))
                    .as("Expected PREMATURE_RESEND_TIMEOUT on main:\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("EndOfStream(TIMEOUT");
        }

        @Test
        @DisplayName("D3 (NEW): out-of-order storage after forwarding ACKs block 10 while block 9 is unstored")
        void d3_outOfOrderStorageAfterForwardingCausesEarlyAck() {
            final PublishItfTrace trace = loadTrace("defect_d3_ooo_storage_early_ack.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);

            assertThat(report.hasViolation(ViolationKind.EARLY_ACK))
                    .as("Expected EARLY_ACK under out-of-order storage after forwarding:\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.storedBlocks()).doesNotContain(9L).contains(10L);
            assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("BlockAcknowledgement(10)");
        }

        @Test
        @DisplayName("D4 (NEW / BN-side M2): healthy skipped publisher never receives ACK or ResendBlock")
        void d4_unsettledSkipWhenWinnerFailsAfterSuccessorCompletes() {
            final PublishItfTrace trace = loadTrace("defect_d4_unsettled_skip.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, true);

            assertThat(report.hasViolation(ViolationKind.UNSETTLED_SKIP))
                    .as(
                            "Expected UNSETTLED_SKIP when resend is never pushed to healthy skipped publisher:\n%s",
                            report.formatReport())
                    .isTrue();
        }

        @Test
        @DisplayName("D5 (NEW): BlockAcknowledgement emitted after EndOfStream(BAD_BLOCK_PROOF) on ended stream")
        void d5_responseEmittedAfterEndOfStreamBadBlockProof() {
            final PublishItfTrace trace = loadTrace("defect_d5_response_after_eos.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);

            assertThat(report.hasViolation(ViolationKind.RESPONSE_AFTER_END_OF_STREAM))
                    .as("Expected RESPONSE_AFTER_END_OF_STREAM on main:\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply())
                    .contains("EndOfStream(BAD_BLOCK_PROOF)")
                    .contains("BlockAcknowledgement(9)");
        }

        @Test
        @DisplayName("D5b (NEW): BlockAcknowledgement emitted after EndOfStream(TIMEOUT) before 10ms shutdown drains")
        void d5b_responseEmittedAfterEndOfStreamDuringDelayedTimeoutShutdown() {
            final PublishItfTrace trace = new PublishItfTrace(
                    TraceMetadata.handwritten("defect-d5b-ack-after-timeout-eos", 8L, 13L, 3),
                    List.of(
                            Step.sendHeader(1, "pubA", 9L), // pubA stalls on 9
                            Step.sendHeader(2, "pubB", 9L), // SkipBlock(9)
                            Step.sendHeader(3, "pubB", 10L),
                            Step.sendEnd(4, "pubB", 10L),
                            Step.sendHeader(5, "pubB", 11L),
                            Step.sendEnd(6, "pubB", 11L),
                            Step.sendHeader(7, "pubB", 12L),
                            Step.sendEnd(8, "pubB", 12L),
                            Step.sendHeader(9, "pubB", 13L),
                            Step.sendEnd(10, "pubB", 13L), // sends EndOfStream(TIMEOUT) to pubA, 10ms delay!
                            // Before scheduledExecutor drains, pubB resends 9 and 9 persists -> Ack(9) sent to pubA!
                            Step.sendHeader(11, "pubB", 9L),
                            Step.sendEnd(12, "pubB", 9L),
                            Step.forward(13, 9L),
                            Step.verifyOk(14, 9L),
                            Step.persistOk(15, 9L)));

            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);
            assertThat(report.hasViolation(ViolationKind.RESPONSE_AFTER_END_OF_STREAM))
                    .as("Expected Ack(9) emitted on pubA after EndOfStream(TIMEOUT):\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply())
                    .contains("EndOfStream(TIMEOUT)")
                    .contains("BlockAcknowledgement(9)");
        }

        @Test
        @DisplayName(
                "D6 (NEW / BN#3436): innocent earlier supplier killed with BAD_BLOCK_PROOF instead of bad resender")
        void d6_wrongSupplierTerminatedOnBadBlockProof() {
            final PublishItfTrace trace = loadTrace("defect_d6_wrong_supplier.itf.json");
            final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);

            assertThat(report.hasViolation(ViolationKind.WRONG_SUPPLIER_TERMINATED))
                    .as("Expected WRONG_SUPPLIER_TERMINATED on main:\n%s", report.formatReport())
                    .isTrue();
            assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("EndOfStream(BAD_BLOCK_PROOF");
        }
    }

    // =========================================================================
    // 4. Optional External Trace Directory Replay (used by run-pilot.sh & CI)
    // =========================================================================

    @Nested
    @DisplayName("Optional live-generated Quint trace directory replay")
    class ExternalTraceDirectoryReplayTests {

        @Test
        @DisplayName("replays freshly generated clean traces when -DpublishModel.traceDir is configured")
        void replaysExternalCleanTracesIfConfigured() throws IOException {
            final String dirProp = System.getProperty("publishModel.traceDir");
            if (dirProp == null || dirProp.isBlank()) {
                return;
            }
            final Path dir = Path.of(dirProp);
            assertThat(dir).isDirectory();
            try (Stream<Path> files = Files.list(dir)) {
                final List<Path> cleanFiles = files.filter(
                                p -> p.getFileName().toString().startsWith("clean_")
                                        && p.getFileName().toString().endsWith(".itf.json"))
                        .sorted()
                        .toList();
                assertThat(cleanFiles)
                        .as("expected at least one clean_*.itf.json trace in %s", dir)
                        .isNotEmpty();
                for (final Path tracePath : cleanFiles) {
                    final String name = tracePath.getFileName().toString();
                    final boolean singlePub = name.contains("1pub");
                    final long maxBlock = name.contains("resend") ? 14L : 10L;
                    final TraceMetadata meta = new TraceMetadata(
                            name,
                            System.getProperty("publishModel.modelRevision", "live-ci"),
                            System.getProperty("publishModel.quintVersion", "0.33.0"),
                            "external",
                            "clean-replay",
                            "base=8, max=" + maxBlock + ", stallK=3",
                            System.getProperty("publishModel.seed", "external"),
                            8L,
                            maxBlock,
                            3,
                            true,
                            "clean");
                    final PublishItfTrace trace = PublishItfTrace.loadFromPath(tracePath, meta);
                    final List<String> pubs = singlePub ? List.of("pubA") : List.of("pubA", "pubB");
                    final ReplayReport report = PublishModelReplayHarness.replay(trace, pubs);
                    assertThat(report.passed()).as(report.formatReport()).isTrue();
                }
            }
        }
    }
}

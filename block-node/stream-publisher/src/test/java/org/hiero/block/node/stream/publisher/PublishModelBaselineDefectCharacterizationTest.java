// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.publisher;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ReplayReport;
import org.hiero.block.node.stream.publisher.PublishContractChecker.ViolationKind;
import org.hiero.block.node.stream.publisher.PublishItfTrace.Step;
import org.hiero.block.node.stream.publisher.PublishItfTrace.TraceMetadata;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/// Isolated baseline defect-characterization replays against current `main`
/// (`LiveStreamPublisherManager` and `PublisherHandler`).
///
/// These tests are opt-in (`-DpublishModel.characterizeBaselineDefects=true`) so that landing a
/// production fix (such as fork PR #1 for D1/D2) NEVER turns the default `./gradlew :stream-publisher:test`
/// suite red. When a defect is fixed in production, promote its trace into [PublishModelReplayTest]
/// asserting `report.passed() == true` as a permanent regression test.
///
/// Run explicitly against `main`:
/// ```
/// ./gradlew :stream-publisher:test \
///   --tests "org.hiero.block.node.stream.publisher.PublishModelBaselineDefectCharacterizationTest" \
///   -DpublishModel.characterizeBaselineDefects=true
/// ```
@DisplayName("Publish protocol baseline defect characterizations on main (opt-in)")
@EnabledIfSystemProperty(named = "publishModel.characterizeBaselineDefects", matches = "true")
class PublishModelBaselineDefectCharacterizationTest {

    private static final Map<String, TraceMetadata> MANIFEST = PublishItfTrace.loadManifestFromClasspath();

    private static PublishItfTrace loadTrace(final String fileName) {
        final TraceMetadata meta = MANIFEST.get(fileName);
        assertThat(meta).as("manifest entry must exist for trace %s", fileName).isNotNull();
        return PublishItfTrace.loadFromClasspath(fileName, meta);
    }

    @Test
    @DisplayName("D1 (PR #1 / M1): persistence failure reset forgets block 9 and later ACKs block 10")
    void d1_persistenceFailureResetCausesEarlyAck() {
        final PublishItfTrace trace = loadTrace("defect_d1_persist_fail_early_ack.itf.json");
        assertThat(trace.metaStatus()).isEqualTo("violation");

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
                        Step.verifyFail(11, 11L, "verifyEndAll"), // reset clears blocksToResend
                        Step.drainScheduled(12),
                        Step.connect(13, "pubA"),
                        Step.persistOk(14, 10L))); // 10 acknowledged while 9 is missing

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
        assertThat(trace.metaStatus()).isEqualTo("violation");

        final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);
        assertThat(report.hasViolation(ViolationKind.PREMATURE_RESEND_TIMEOUT))
                .as("Expected PREMATURE_RESEND_TIMEOUT on main:\n%s", report.formatReport())
                .isTrue();
        assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("EndOfStream(TIMEOUT");
    }

    @Test
    @DisplayName(
            "D3 (documented unaddressed in PR #1): out-of-order storage after forwarding ACKs 10 while 9 is unstored")
    void d3_outOfOrderStorageAfterForwardingCausesEarlyAck() {
        final PublishItfTrace trace = loadTrace("defect_d3_ooo_storage_early_ack.itf.json");
        assertThat(trace.metaStatus()).isEqualTo("violation");

        final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);
        assertThat(report.hasViolation(ViolationKind.EARLY_ACK))
                .as("Expected EARLY_ACK under out-of-order storage after forwarding:\n%s", report.formatReport())
                .isTrue();
        assertThat(report.storedBlocks()).doesNotContain(9L).contains(10L);
        assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("BlockAcknowledgement(10)");
    }

    @Test
    @DisplayName(
            "D4 (quiescent-boundary characterization): SkipBlock(9) stays unsettled when no further block completes")
    void d4_unsettledSkipAtQuiescentTrafficBoundary() {
        // Establishes that because ResendBlock is only emitted inside endOfBlock(), a healthy
        // skipped publisher receives neither Ack(>=9) nor ResendBlock(9) if traffic stops at the
        // schedule boundary (e.g. under CN backpressure or at the end of a burst). Under continued
        // traffic, completing block 11 does return ResendBlock(9) (see PublishModelReplayTest).
        final PublishItfTrace trace = loadTrace("defect_d4_unsettled_skip.itf.json");
        assertThat(trace.metaStatus()).isEqualTo("violation");

        final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, true);
        assertThat(report.hasViolation(ViolationKind.UNSETTLED_SKIP))
                .as("Expected UNSETTLED_SKIP at quiescent boundary on main:\n%s", report.formatReport())
                .isTrue();
    }

    @Test
    @DisplayName("D5: BlockAcknowledgement emitted after EndOfStream(BAD_BLOCK_PROOF) on ended stream")
    void d5_responseEmittedAfterEndOfStreamBadBlockProof() {
        final PublishItfTrace trace = loadTrace("defect_d5_response_after_eos.itf.json");
        assertThat(trace.metaStatus()).isEqualTo("violation");

        final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);
        assertThat(report.hasViolation(ViolationKind.RESPONSE_AFTER_END_OF_STREAM))
                .as("Expected RESPONSE_AFTER_END_OF_STREAM on main:\n%s", report.formatReport())
                .isTrue();
        assertThat(report.firstViolation().unexpectedOrMissingReply())
                .contains("EndOfStream(BAD_BLOCK_PROOF)")
                .contains("BlockAcknowledgement(9)");
    }

    @Test
    @DisplayName("D5b: BlockAcknowledgement emitted after EndOfStream(TIMEOUT) before 10ms shutdown drains")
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
                        Step.sendEnd(10, "pubB", 13L), // sends EndOfStream(TIMEOUT) to pubA, 10ms delay
                        // Before scheduledExecutor drains, pubB resends 9 and 9 persists -> Ack(9) sent to pubA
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
    @DisplayName("D6 (tracked in hiero-block-node#3436): innocent earlier supplier killed with BAD_BLOCK_PROOF")
    void d6_wrongSupplierTerminatedOnBadBlockProof() {
        final PublishItfTrace trace = loadTrace("defect_d6_wrong_supplier.itf.json");
        assertThat(trace.metaStatus()).isEqualTo("violation");

        final ReplayReport report = PublishModelReplayHarness.replay(trace, List.of("pubA", "pubB"), false, false);
        assertThat(report.hasViolation(ViolationKind.WRONG_SUPPLIER_TERMINATED))
                .as("Expected WRONG_SUPPLIER_TERMINATED on main:\n%s", report.formatReport())
                .isTrue();
        assertThat(report.firstViolation().unexpectedOrMissingReply()).contains("EndOfStream(BAD_BLOCK_PROOF");
    }
}

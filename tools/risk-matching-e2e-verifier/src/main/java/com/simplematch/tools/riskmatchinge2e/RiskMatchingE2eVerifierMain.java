package com.simplematch.tools.riskmatchinge2e;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MarketReferenceArtifactStartupValidator;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.tools.riskmatchinge2e.RiskAdmissionProbe.SubmissionObservation;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Deployed RM-1 verifier entry point.
 *
 * <p>Submits one real Risk order and proves the resulting MatchingCommand on the
 * production {@code matching.commands} topic. The former combined Risk/Connect
 * restart-and-replay operator used a separate REPLAY mode, which was retired
 * with that operator. This entry now verifies only the command-topic boundary.
 */
public final class RiskMatchingE2eVerifierMain {
  private static final System.Logger LOGGER =
      System.getLogger(RiskMatchingE2eVerifierMain.class.getName());

  private RiskMatchingE2eVerifierMain() {}

  /** Runs one bounded deployed verification and emits its business observation. */
  public static void main(String[] args) throws Exception {
    final VerifierArguments arguments = VerifierArguments.parse(args);
    final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    final VerificationDeadline deadline =
        VerificationDeadline.start(arguments.timeout());
    final byte[] artifactBytes = Files.readAllBytes(arguments.artifact().artifactPath());
    final String checksum = Files.readString(arguments.artifact().checksumPath()).trim();
    final VerifiedMarketReferenceArtifact verified =
        new MarketReferenceArtifactStartupValidator(json)
            .validate(artifactBytes, checksum, arguments.run().tradingDay());
    final RiskMatchingScenario.Scenario scenario =
        RiskMatchingScenario.create(verified, arguments.run(), Instant.now(), arguments.side());

    final var observed = verifyInitialScenario(arguments, scenario, deadline);
    final var observation = Map.of(
        "selected", Map.of(
            "runId", scenario.run().runId(),
            "tradingDay", scenario.run().tradingDay().toString(),
            "artifactContentSha256", scenario.market().artifactContentSha256(),
            "routingAlgorithmVersion", scenario.market().routingAlgorithmVersion(),
            "expectedPartition", scenario.market().expectedPartition()),
        "request", Map.of(
            "commandId", scenario.request().getCommandId(),
            "orderId", scenario.request().getOrderId()),
        "record", Map.of("payloadBase64", observed.payloadBase64()));
    // The native Job log is the CLI's output transport, not diagnostic logging.
    final var output = System.out;
    output.write((json.writeValueAsString(Map.of("rm1Observation", observation)) + "\n")
        .getBytes(StandardCharsets.UTF_8));
    if (output.checkError()) {
      throw new IOException("Could not emit the Risk command observation");
    }
  }

  private static KafkaMatchingCommandProbe.ProbeResult verifyInitialScenario(
      VerifierArguments arguments,
      RiskMatchingScenario.Scenario scenario,
      VerificationDeadline deadline) throws Exception {
    final VerifierArguments.ServiceEndpoints services = arguments.services();
    final ManagedChannel channel = createRiskChannel(services.riskTarget());

    try (KafkaMatchingCommandProbe kafka =
        new KafkaMatchingCommandProbe(
            services.kafkaBootstrap(), services.topic(), arguments.run().runId())) {
      final Map<Integer, Long> offsetsBefore = snapshotOffsets(kafka);

      final RiskAdmissionProbe admissionProbe = new RiskAdmissionProbe(channel);
      final SubmissionObservation submission = admissionProbe.submit(scenario, deadline);
      LOGGER.log(System.Logger.Level.INFO, "RM-1 Risk submission transport status {0}",
          submission.grpcCode());
      admissionProbe.awaitAccepted(scenario, submission, deadline);

      final Duration kafkaBudget =
          deadline.requireRemaining(
              VerificationFailure.Stage.KAFKA_OBSERVATION,
              VerificationFailure.Code.KAFKA_COMMAND_NOT_OBSERVED,
              "verifier deadline expired before matching command observation");
      final KafkaMatchingCommandProbe.ProbeResult observed =
          awaitCommand(kafka, scenario, offsetsBefore, kafkaBudget);
      validateMatchingCommand(scenario, observed);

      return observed;
    } finally {
      closeRiskChannel(channel);
    }
  }

  private static ManagedChannel createRiskChannel(String target) {
    return ManagedChannelBuilder.forTarget(target).usePlaintext().build();
  }

  private static void closeRiskChannel(ManagedChannel channel) throws InterruptedException {
    channel.shutdownNow();
    channel.awaitTermination(5, TimeUnit.SECONDS);
  }

  private static Map<Integer, Long> snapshotOffsets(KafkaMatchingCommandProbe kafka) {
    try {
      return kafka.snapshotEndOffsets();
    } catch (RuntimeException failure) {
      throw new VerificationFailure(
          VerificationFailure.Stage.KAFKA_OBSERVATION,
          VerificationFailure.Code.KAFKA_OBSERVATION_FAILED,
          "could not snapshot matching.commands offsets before Risk submission",
          failure);
    }
  }

  private static KafkaMatchingCommandProbe.ProbeResult awaitCommand(
      KafkaMatchingCommandProbe kafka,
      RiskMatchingScenario.Scenario scenario,
      Map<Integer, Long> offsetsBefore,
      Duration timeout) {
    try {
      return kafka.awaitCommand(
          scenario.command().commandId().toString(),
          scenario.market().expectedPartition(),
          offsetsBefore,
          timeout);
    } catch (RuntimeException failure) {
      final String message =
          failure.getMessage() == null
              ? "matching command observation failed"
              : failure.getMessage();
      throw new VerificationFailure(
          VerificationFailure.Stage.KAFKA_OBSERVATION,
          VerificationFailure.Code.KAFKA_COMMAND_NOT_OBSERVED,
          message,
          failure);
    }
  }

  private static void validateMatchingCommand(
      RiskMatchingScenario.Scenario scenario,
      KafkaMatchingCommandProbe.ProbeResult observed) {
    try {
      RiskMatchingScenario.validateMatchingCommand(scenario, observed.command());
    } catch (RuntimeException failure) {
      final String message =
          failure.getMessage() == null
              ? "matching command validation failed"
              : failure.getMessage();
      throw new VerificationFailure(
          VerificationFailure.Stage.KAFKA_VALIDATION,
          VerificationFailure.Code.KAFKA_COMMAND_INVALID,
          message,
          failure);
    }
  }
}

package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.accountservice.AccountServiceApplication;
import com.simplematch.riskservice.RiskServiceApplication;
import java.io.IOException;
import java.lang.classfile.ClassFile;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.classfile.constantpool.Utf8Entry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Rejects direct Kafka producer references in compiled outbox-owned service bytecode. */
class CompiledOutboxPublisherGuardTest {
  private static final Pattern SPRING_PRODUCER =
      Pattern.compile("org/springframework/kafka/core/[^;/]*(?:KafkaTemplate|ProducerFactory)");

  private static final Map<String, Class<?>> OUTBOX_OWNERS =
      Map.of(
          ":services:risk-service", RiskServiceApplication.class,
          ":services:account-service", AccountServiceApplication.class);

  @Test
  void compiledOwnersPublishThroughTheirTransactionalOutbox() throws Exception {
    for (var entry : OUTBOX_OWNERS.entrySet()) {
      final String owner = entry.getKey();
      final Path location =
          Path.of(entry.getValue().getProtectionDomain().getCodeSource().getLocation().toURI());
      final int examined =
          Files.isDirectory(location)
              ? scanDirectory(owner, location)
              : scanJar(owner, location);
      assertTrue(examined > 0, "No compiled classes found for " + owner + " at " + location);
    }
  }

  private int scanDirectory(String owner, Path root) throws IOException {
    int examined = 0;
    try (var paths = Files.walk(root)) {
      for (Path file : paths.filter(path -> path.toString().endsWith(".class")).toList()) {
        assertNoProducerReferences(
            owner, root.relativize(file).toString(), Files.readAllBytes(file));
        examined++;
      }
    }
    return examined;
  }

  private int scanJar(String owner, Path jarPath) throws IOException {
    int examined = 0;
    try (var jar = new JarFile(jarPath.toFile())) {
      final Enumeration<JarEntry> entries = jar.entries();
      while (entries.hasMoreElements()) {
        final JarEntry entry = entries.nextElement();
        if (entry.isDirectory() || !entry.getName().endsWith(".class")) {
          continue;
        }
        try (var input = jar.getInputStream(entry)) {
          assertNoProducerReferences(owner, entry.getName(), input.readAllBytes());
        }
        examined++;
      }
    }
    return examined;
  }

  private void assertNoProducerReferences(String owner, String classPath, byte[] bytes) {
    final List<String> violations = producerReferences(bytes);
    assertTrue(
        violations.isEmpty(),
        () ->
            "Direct Kafka producer dependency in "
                + owner
                + " ("
                + classPath
                + "): "
                + violations);
  }

  private List<String> producerReferences(byte[] bytes) {
    final List<String> references = new ArrayList<>();
    for (var entry : ClassFile.of().parse(bytes).constantPool()) {
      final String value =
          switch (entry) {
            case ClassEntry type -> type.asInternalName();
            case Utf8Entry text -> text.stringValue();
            default -> "";
          };
      if (value.startsWith("org/apache/kafka/clients/producer/")
          || value.contains("Lorg/apache/kafka/clients/producer/")
          || SPRING_PRODUCER.matcher(value).find()) {
        references.add(value);
      }
    }
    return references;
  }
}

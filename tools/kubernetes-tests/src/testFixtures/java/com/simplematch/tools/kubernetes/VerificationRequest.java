package com.simplematch.tools.kubernetes;

import java.nio.file.Path;

/**
 * Selects one fresh verification evidence destination.
 *
 * @param evidence new evidence destination
 */
public record VerificationRequest(Path evidence) {}

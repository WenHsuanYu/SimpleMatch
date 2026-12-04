package com.simplematch.tools.kubernetes;

import java.nio.file.Path;

/**
 * Selects one fresh temporary verification workspace and shared coordination.
 *
 * @param evidence new evidence destination
 * @param coordination directory shared by all worktrees using this environment
 */
public record VerificationRequest(Path evidence, Path coordination) {}

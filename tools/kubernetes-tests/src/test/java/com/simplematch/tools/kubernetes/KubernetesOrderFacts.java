package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.FixReceipt;

/** Collected protocol and durable observations for one public order. */
record KubernetesOrderFacts(JsonNode admission, JsonNode delivery, JsonNode durable,
    FixReceipt completed) {}

# FIX Spec / DataDictionary

This directory retains the repository's optional FIX 4.4 XML dictionary.
The checked-in acceptor configuration enables dictionary validation but does
not explicitly select this file; actual runtime selection depends on the
resolved QuickFIX/J configuration.

## Where is `FIX44.xml`?

The repository-local runtime dictionary is now:

- `FIX44.xml`

The checked-in acceptor config contains a **commented example**, not an active dictionary override:

- `../acceptor.cfg` → `#DataDictionary=fix-spec/FIX44.xml`

`UseDataDictionary=Y` is active. QuickFIX/J selects its configured or built-in
FIX 4.4 dictionary unless the operator explicitly enables a `DataDictionary` path.
The existence of the local XML file does not prove which dictionary the running
acceptor loaded. Verify the resolved configuration before certification.

This path is intentionally independent of the old vendored C++ QuickFIX layout so the Java gateway
can keep running even after the C++ service and vendored shared library assets are removed.

## Custom tags / counterparty dictionaries

If your counterparty requires custom tags or a modified dictionary, you have two common options:

1) Create a new dictionary under `config/quickfix/fix-spec/`, such as
   `config/quickfix/fix-spec/FIX44-custom.xml`. Set `DataDictionary` to its
   runtime-resolved path in the selected acceptor configuration.

2) Keep your custom dictionary outside the repo and set `DataDictionary` via an environment-specific
   config.

Keep the runtime dictionary path stable per environment to avoid validation mismatches.

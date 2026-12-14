REVOKE ALL ON ALL TABLES IN SCHEMA unified_market_data FROM PUBLIC, unified_market_data_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA unified_market_data FROM PUBLIC, unified_market_data_runtime;
GRANT SELECT, INSERT ON unified_market_data.unified_generation,
    unified_market_data.unified_source_inbox TO unified_market_data_runtime;
GRANT SELECT, INSERT, UPDATE ON unified_market_data.unified_partition_progress
    TO unified_market_data_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON unified_market_data.unified_order_book_entries,
    unified_market_data.unified_instrument_latest TO unified_market_data_runtime;

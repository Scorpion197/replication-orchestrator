-- Isolated destination databases, one per demonstration pipeline.
CREATE DATABASE IF NOT EXISTS demo_orders;
CREATE DATABASE IF NOT EXISTS demo_customers;
CREATE DATABASE IF NOT EXISTS demo_events;
-- Destination namespaces for the M2 control-plane demo.
CREATE DATABASE IF NOT EXISTS cp_orders;
CREATE DATABASE IF NOT EXISTS cp_customers;
CREATE DATABASE IF NOT EXISTS cp_events;

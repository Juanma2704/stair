-- P12.35 D-MG2: a Batch spec stored as {"Batch":{"topic":...}} becomes "Batch"
-- (P12.31 PD13), and a Batch pipeline keeps a Singleton parallelism.
-- Deterministic and idempotent: a second run matches no row. Portable SQL.
UPDATE task_spec SET body = '"Batch"' WHERE body LIKE '{"Batch":{%';
UPDATE pipeline SET parallelism = '"Singleton"'
WHERE kind = 'batch' AND parallelism LIKE '{"Partitioned"%';

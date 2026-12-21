\echo Use "CREATE EXTENSION ember" to load this file. \quit

-- Submissions the sensor sent to the agent's socket and dropped since the server started.
CREATE FUNCTION ember_stats(OUT sent bigint, OUT dropped bigint)
RETURNS record
AS 'MODULE_PATHNAME', 'ember_stats'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

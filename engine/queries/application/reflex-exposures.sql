-- Reflex Engine _read_exposures with a fixed report date and unique output names.
SELECT ece.event_id,
       e.name AS event_name,
       e.confidence,
       ece.company_id,
       c.name AS company_name,
       ece.recall_score,
       ece.precision_score,
       ece.exposure_score,
       ece.evidence_refs
FROM reflex.event_company_exposures ece
JOIN reflex.events e ON e.id = ece.event_id
JOIN reflex.companies c ON c.id = ece.company_id
WHERE e.start_date <= DATE '2024-01-31'
ORDER BY ece.event_id, ece.company_id;

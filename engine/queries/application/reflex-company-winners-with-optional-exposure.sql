-- Highest stored opportunity per company, retaining scores without exposure details.
SELECT DISTINCT ON (os.company_id) os.opportunity_score, os.score_date, os.event_id, e.name AS event_name,
       c.name AS company_name, c.id AS company_id, os.event_strength,
       os.company_exposure, os.fundamental_inflection, os.valuation_attractiveness,
       os.market_underreaction, os.evidence_quality, os.time_decay,
       os.model_version, os.feature_ref, ece.evidence_refs, ece.validation_status
FROM reflex.opportunity_scores os
JOIN reflex.events e ON e.id = os.event_id
JOIN reflex.companies c ON c.id = os.company_id
LEFT JOIN reflex.event_company_exposures ece
  ON ece.event_id = os.event_id AND ece.company_id = os.company_id
WHERE os.score_date = DATE '2024-01-31' AND os.model_version = 'fixture-v1'
ORDER BY os.company_id, os.opportunity_score DESC NULLS LAST, os.id, ece.id, e.id, c.id;

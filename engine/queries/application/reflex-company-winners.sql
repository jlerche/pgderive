-- Highest stored opportunity score per company for the selected date and model.
SELECT DISTINCT ON (os.company_id) os.company_id, c.name AS company_name,
       os.id AS score_id, os.opportunity_score
FROM reflex.opportunity_scores os
JOIN reflex.companies c ON c.id = os.company_id
WHERE os.score_date = DATE '2024-01-31' AND os.model_version = 'fixture-v1'
ORDER BY os.company_id, os.opportunity_score DESC NULLS LAST, os.id, c.id;

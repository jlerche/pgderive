-- Continuous audit of Reflex Engine's opportunity_score >= alert_threshold policy
-- using the saved alert threshold and its linked opportunity score.
SELECT a.id AS alert_id, s.opportunity_score, a.threshold, a.status
FROM reflex.alerts a
JOIN reflex.opportunity_scores s ON s.id = a.opportunity_score_id
WHERE a.alert_type = 'opportunity_score_threshold'
  AND s.opportunity_score >= a.threshold;

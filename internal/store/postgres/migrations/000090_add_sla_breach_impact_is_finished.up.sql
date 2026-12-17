-- the potential-SLA breach subscriber caps alerts to WARNING for an impacted job whose
-- run has already finished; the publisher stamps the flag when it records the blast radius
ALTER TABLE sla_breach_impact
    ADD COLUMN IF NOT EXISTS impacted_finished BOOLEAN NOT NULL DEFAULT FALSE;

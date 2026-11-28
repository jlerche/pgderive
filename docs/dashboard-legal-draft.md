# Pgderive legal materials for review

## Terms of Service

Use [Common Paper's Terms of Service v2.1](https://commonpaper.com/standards/terms-of-service/)
as the starting point for a B2B self-service agreement. It uses a provider-specific
cover page and incorporates the versioned agreement by reference.

Proposed service description for the cover page:

> Pgderive maintains supported SQL query results as connected PostgreSQL data
> changes. The dashboard lets authorized organization members configure source
> connections and queries, manage access, and view operational status and
> bounded samples of committed results.

The cover page needs the contracting entity and legal contact, the supported
plans and billing and cancellation terms, the support commitment, applicable
law and venue, liability terms, and any data-processing agreement. Record those
decisions before enabling an agreement or asking users to accept it.

## Privacy notice draft

Pgderive uses account names and email addresses to administer accounts,
authenticate users, verify email addresses, reset passwords, and send
organization invitations. The dashboard uses a session cookie to maintain a
signed-in session. Organization membership and roles determine which workspace
resources a person can access.

When an organization connects a database, Pgderive uses the supplied connection
settings and credentials to access the configured PostgreSQL source. The
control plane stores source credentials encrypted and does not return stored
passwords to the dashboard. Pgderive processes changes from the configured
publication to maintain the query results. The dashboard can display bounded
samples of committed results to authorized organization members. The engine
stores arrangement state in object storage and records durable progress in
PostgreSQL.

Before publication, confirm the operating entity and privacy contact, deployment
regions, hosting and mail providers, logging and analytics, disclosure practices,
retention and deletion schedules, and how users can exercise privacy rights.
Check separately how customer-controlled PostgreSQL data is covered under the
service terms and any data-processing agreement. The
[California Attorney General's privacy policy guidance](https://oag.ca.gov/node/45148)
is a reference for the notice's structure and disclosures.

## Dashboard links

The dashboard build accepts `VITE_TERMS_URL` and `VITE_PRIVACY_URL` for approved
public HTTPS destinations. Both destinations are required before the pair is
displayed. This document is a review draft and is outside the dashboard bundle.

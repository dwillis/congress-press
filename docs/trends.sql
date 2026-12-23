-- One row per month keeps the result below Datasette's row limit.
-- For a phrase, drive the join from FTS5, then look up the matching rows.
WITH records AS (
  SELECT r.rowid AS id, r.month AS month, r.date,
         CASE WHEN r.domain='web.archive.org' THEN lower(r.url) ELSE lower(r.domain) END AS site,
         r.bioguide_id AS bio, r.party, r.state, r.chamber
  FROM /*fts releases_fts CROSS JOIN */ releases AS r NOT INDEXED
  WHERE /*fts r.rowid=releases_fts.rowid AND releases_fts MATCH :phrase AND */ r.collection='member' AND r.bioguide_id GLOB '[A-Z][0-9][0-9][0-9][0-9][0-9][0-9]'
    AND r.month = substr(r.date, 1, 7) AND r.date = date(r.date, '+0 days')
), offices AS (
  SELECT *, site IN ('www.collins.senate.gov','collins.senate.gov') AND bio='C001129' AS collins,
            site IN ('www.kennedy.house.gov','kennedy.house.gov') AND bio='K000393'
            AND date >= '2024-05' AS kennedy
  FROM records
), normalized AS (
  SELECT id, month,
         CASE WHEN collins THEN 'C001035' WHEN kennedy THEN 'K000402' ELSE bio END AS member,
         CASE WHEN collins THEN 'R' WHEN kennedy THEN 'D' ELSE substr(party,1,1) END AS party_code,
         CASE WHEN collins THEN 'ME' WHEN kennedy THEN 'NY' ELSE state END AS region,
         CASE WHEN site LIKE '%.senate.gov%' THEN 'S' WHEN site LIKE '%.house.gov%' THEN 'H'
              ELSE substr(chamber,1,1) END AS house
  FROM offices
)
-- Monthly totals
, counts AS (
  SELECT month, member, party_code, region, house, count(*) AS n
  FROM normalized GROUP BY 1,2,3,4,5
)
SELECT month, json_group_array(json_array(member,party_code,region,house,n)) AS counts,
       (SELECT value FROM _meta WHERE key='last_build') AS version
FROM counts GROUP BY month ORDER BY month

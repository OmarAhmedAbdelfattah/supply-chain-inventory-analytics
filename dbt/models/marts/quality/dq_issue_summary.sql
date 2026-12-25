select
    issue_type,
    count(*) as affected,
    min(issue_date) as first_seen,
    max(issue_date) as last_seen
from {{ ref('dq_issues') }}
group by issue_type

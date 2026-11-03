select id, title
from todos
where owner = :owner
order by created_at desc

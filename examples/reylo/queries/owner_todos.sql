select id, title, done, created_at
from todos
where owner = :owner

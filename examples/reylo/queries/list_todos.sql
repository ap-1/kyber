select id, title, done, created_at
from todos
where owner = :owner and not done
order by created_at desc, id
limit 50

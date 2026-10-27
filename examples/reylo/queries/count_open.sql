select count(*) as open
from todos
where owner = :owner and not done

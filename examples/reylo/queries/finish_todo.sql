update todos set done = true
where id = :id
returning id

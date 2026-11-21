select
	sum(l_extendedprice * l_discount) as revenue
from
	:lineitem
where
	l_shipdate >= $1
	and l_shipdate < DATE_ADD($1, INTERVAL 1 YEAR)
	and l_discount between ($2 / 100.00) - 0.01 and ($2 / 100.00) + 0.01
	and l_quantity < $3;

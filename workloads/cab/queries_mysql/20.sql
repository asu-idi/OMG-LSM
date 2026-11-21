select
	s_name,
	s_address
from
	:supplier,
	:nation
where
	s_suppkey in (
		select
			ps_suppkey
		from
			:partsupp
		where
			ps_partkey in (
				select
					p_partkey
				from
					:part
				where
					p_name like CONCAT($1, '%')
			)
			and ps_availqty > (
				select
					0.5 * sum(l_quantity)
				from
					:lineitem
				where
					l_partkey = ps_partkey
					and l_suppkey = ps_suppkey
					and l_shipdate >= $2
					and l_shipdate < DATE_ADD($2, INTERVAL 1 YEAR)
			)
	)
	and s_nationkey = n_nationkey
	and n_name = $3
order by
	s_name;

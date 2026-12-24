select m.month_local, m.generation_mwh, sum(x.generation_mwh) as mix_mwh
from {{ ref('agg_power_monthly') }} as m
inner join {{ ref('agg_generation_mix_monthly') }} as x using (month_local)
where m.is_complete
group by all
having abs(m.generation_mwh - mix_mwh) > 1

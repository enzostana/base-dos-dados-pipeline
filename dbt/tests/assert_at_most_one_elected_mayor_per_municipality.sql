-- Fails if any municipality has more than one elected mayor in the decisive round.
-- Municipalities with 0 elected mayors (e.g., sub judice or supplementary elections)
-- are handled as a warning in assert_single_elected_mayor_per_municipality.sql.

with mayor_winners as (
    select
        id_municipio,
        sum(case when is_eleito then 1 else 0 end) as qtd_prefeitos_eleitos
    from {{ ref('int_eleicao_candidato_votos') }}
    where cargo = 'prefeito'
      and is_turno_decisivo
    group by 1
)

select *
from mayor_winners
where qtd_prefeitos_eleitos > 1

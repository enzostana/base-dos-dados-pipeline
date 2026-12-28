-- Fails if any municipality does not have exactly one elected mayor in the decisive round.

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
where qtd_prefeitos_eleitos <> 1

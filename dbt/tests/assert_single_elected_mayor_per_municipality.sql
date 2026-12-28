{{ config(severity='warn') }}
-- Warns (without failing the build) if any municipality does not have exactly one
-- elected mayor in the decisive round. In official TSE data, municipalities can
-- legitimately have 0 defined elected mayors due to sub judice candidacies, annulled
-- results, or pending supplementary elections; those municipalities are preserved in
-- mart_eleicao_pib_municipio with is_resultado_prefeito_pendente = true.
-- Duplicate elected mayors (> 1) are guarded as an error in
-- assert_at_most_one_elected_mayor_per_municipality.sql.

with mayor_winners as (
    select
        e.id_municipio,
        e.nome_municipio,
        coalesce(
            sum(case when v.is_eleito then 1 else 0 end),
            0
        ) as qtd_prefeitos_eleitos
    from {{ ref('int_municipio_economia') }} as e
    left join {{ ref('int_eleicao_candidato_votos') }} as v
        on e.id_municipio = v.id_municipio
       and v.cargo = 'prefeito'
       and v.is_turno_decisivo
    group by 1, 2
)

select
    id_municipio,
    nome_municipio,
    qtd_prefeitos_eleitos,
    case
        when qtd_prefeitos_eleitos = 0 then 'sem_prefeito_eleito_definido'
        else 'multiplos_prefeitos_eleitos'
    end as status_validacao
from mayor_winners
where qtd_prefeitos_eleitos <> 1

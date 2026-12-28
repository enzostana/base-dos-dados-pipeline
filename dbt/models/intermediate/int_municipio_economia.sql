with pib_series as (
    select
        id_municipio,
        ano_pib,
        pib_brl,
        pib_milhoes_brl,
        impostos_liquidos_brl,
        va_total_brl,
        va_agropecuaria_brl,
        va_industria_brl,
        va_servicos_brl,
        va_adespss_brl,
        lag(pib_brl) over (
            partition by id_municipio
            order by ano_pib
        ) as pib_ano_anterior_brl,
        row_number() over (
            partition by id_municipio
            order by ano_pib desc
        ) as rn_latest
    from {{ ref('stg_ibge_pib') }}
),

latest_pib as (
    select
        id_municipio,
        ano_pib as ano_pib_referencia,
        pib_brl,
        pib_milhoes_brl,
        impostos_liquidos_brl,
        va_total_brl,
        va_agropecuaria_brl,
        va_industria_brl,
        va_servicos_brl,
        va_adespss_brl,
        case
            when pib_ano_anterior_brl is not null and pib_ano_anterior_brl > 0
                then round(((pib_brl - pib_ano_anterior_brl)::double / pib_ano_anterior_brl::double) * 100.0, 2)
        end as crescimento_pib_yoy_pct,
        round((va_agropecuaria_brl::double / nullif(va_total_brl::double, 0)) * 100.0, 2) as pct_va_agropecuaria,
        round((va_industria_brl::double / nullif(va_total_brl::double, 0)) * 100.0, 2) as pct_va_industria,
        round((va_servicos_brl::double / nullif(va_total_brl::double, 0)) * 100.0, 2) as pct_va_servicos,
        round((va_adespss_brl::double / nullif(va_total_brl::double, 0)) * 100.0, 2) as pct_va_adespss,
        ntile(4) over (order by pib_brl asc) as quartil_pib
    from pib_series
    where rn_latest = 1
),

joined as (
    select
        m.id_municipio,
        m.id_municipio_tse,
        m.nome_municipio,
        m.sigla_uf,
        m.nome_uf,
        m.nome_regiao,
        m.nome_regiao_imediata,
        m.nome_regiao_intermediaria,
        m.is_capital_uf,
        coalesce(r.regiao_governo, m.nome_regiao_intermediaria) as regiao_governo,
        coalesce(r.is_regiao_metropolitana, false) as is_regiao_metropolitana,
        p.ano_pib_referencia,
        p.pib_brl,
        p.pib_milhoes_brl,
        p.impostos_liquidos_brl,
        p.va_total_brl,
        p.crescimento_pib_yoy_pct,
        p.pct_va_agropecuaria,
        p.pct_va_industria,
        p.pct_va_servicos,
        p.pct_va_adespss,
        p.quartil_pib,
        case p.quartil_pib
            when 1 then 'Q1 - Smallest GDP'
            when 2 then 'Q2 - Lower-Mid GDP'
            when 3 then 'Q3 - Upper-Mid GDP'
            when 4 then 'Q4 - Largest GDP'
        end as faixa_pib,
        case
            when p.pct_va_industria >= 40.0 then 'industrial_extractive'
            when p.pct_va_adespss >= 35.0 then 'public_sector_dependent'
            when p.pct_va_servicos >= 45.0 then 'services_driven'
            else 'mixed_economy'
        end as perfil_economico
    from {{ ref('stg_bd_municipios') }} as m
    inner join latest_pib as p
        on m.id_municipio = p.id_municipio
    left join {{ ref('rj_regioes_governo') }} as r
        on m.id_municipio = r.id_municipio
)

select * from joined

-- Fails if any required IBGE GDP component is NULL, if municipal GDP does not
-- reconcile with gross value added + net taxes, or if sectoral value added
-- components do not sum to total gross value added.
-- Uses a 0.05% relative tolerance (with a 1.0 BRL absolute floor) to absorb
-- official IBGE integer rounding while catching missing or corrupted components.

with evaluated as (
    select
        pib_municipio_ano_key,
        pib_brl,
        va_total_brl,
        impostos_liquidos_brl,
        va_agropecuaria_brl,
        va_industria_brl,
        va_servicos_brl,
        va_adespss_brl,
        va_agropecuaria_brl + va_industria_brl + va_servicos_brl + va_adespss_brl as soma_va_setores,
        greatest(1.0, abs(cast(pib_brl as {{ dbt.type_float() }})) * 0.0005) as tol_pib_brl,
        greatest(1.0, abs(cast(va_total_brl as {{ dbt.type_float() }})) * 0.0005) as tol_va_brl
    from {{ ref('stg_ibge_pib') }}
)

select
    pib_municipio_ano_key,
    pib_brl,
    va_total_brl,
    impostos_liquidos_brl,
    soma_va_setores
from evaluated
where pib_brl is null
   or va_total_brl is null
   or impostos_liquidos_brl is null
   or va_agropecuaria_brl is null
   or va_industria_brl is null
   or va_servicos_brl is null
   or va_adespss_brl is null
   or abs(cast(pib_brl - (va_total_brl + impostos_liquidos_brl) as {{ dbt.type_float() }})) > tol_pib_brl
   or abs(cast(va_total_brl - soma_va_setores as {{ dbt.type_float() }})) > tol_va_brl

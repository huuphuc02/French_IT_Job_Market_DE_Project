{{ config(materialized='table') }}

with offers as (
    select 
        f.offer_id,
        f.contract_type,
        f.experience_group,
        case 
            when f.salary_min_annual is not null and f.salary_max_annual is not null
                then (f.salary_min_annual + f.salary_max_annual) / 2.0
            when f.salary_min_annual is not null then f.salary_min_annual
            when f.salary_max_annual is not null then f.salary_max_annual
        end as salary_annual_mid,
        dl.dept_name,
        dl.region_name,
        dl.dept_code,
        dr.rome_code,
        dr.rome_label
    from {{ ref('fact_job_offers') }} f 
    left join {{ ref('dim_location') }} dl on f.location_key = dl.location_key
    left join {{ ref('dim_rome') }} dr     on f.rome_key = dr.rome_key
    where f.salary_min_annual is not null or f.salary_max_annual is not null
),

skills as (
    select offer_id, skill_label
    from {{ ref('fact_job_skills') }}
    where skill_label is not null
),

offer_skills as (
    select o.*, s.skill_label
    from offers o
    inner join skills s on o.offer_id = s.offer_id
),

-- 1) Salary by region only
agg_region as (
    select
        'region'        as analysis_type,
        region_name,
        dept_name,
        dept_code,
        cast(null as string)  as experience_group,
        cast(null as string)  as contract_type,
        cast(null as string)  as rome_code,
        cast(null as string)  as rome_label,
        cast(null as string)  as skill_label,
        count(distinct offer_id)                            as offer_count,
        avg(salary_annual_mid)                             as avg_salary_annual,
        min(salary_annual_mid)                             as min_salary_annual,
        max(salary_annual_mid)                             as max_salary_annual,
        APPROX_QUANTILES(salary_annual_mid, 4)[OFFSET(2)]  as median_salary_annual
    from offers
    group by region_name, dept_name, dept_code
    having count(distinct offer_id) > 10
),

-- 2) Salary by experience level only
agg_experience as (
    select
        'experience'    as analysis_type,
        cast(null as string)  as region_name,
        cast(null as string)  as dept_name,
        cast(null as string)  as dept_code,
        experience_group,
        cast(null as string)  as contract_type,
        cast(null as string)  as rome_code,
        cast(null as string)  as rome_label,
        cast(null as string)  as skill_label,
        count(distinct offer_id)                            as offer_count,
        avg(salary_annual_mid)                             as avg_salary_annual,
        min(salary_annual_mid)                             as min_salary_annual,
        max(salary_annual_mid)                             as max_salary_annual,
        APPROX_QUANTILES(salary_annual_mid, 4)[OFFSET(2)]  as median_salary_annual
    from offers
    group by experience_group
    having count(distinct offer_id) > 10
),

-- 3) Salary by contract type only
agg_contract as (
    select
        'contract'      as analysis_type,
        cast(null as string)  as region_name,
        cast(null as string)  as dept_name,
        cast(null as string)  as dept_code,
        cast(null as string)  as experience_group,
        contract_type,
        cast(null as string)  as rome_code,
        cast(null as string)  as rome_label,
        cast(null as string)  as skill_label,
        count(distinct offer_id)                            as offer_count,
        avg(salary_annual_mid)                             as avg_salary_annual,
        min(salary_annual_mid)                             as min_salary_annual,
        max(salary_annual_mid)                             as max_salary_annual,
        APPROX_QUANTILES(salary_annual_mid, 4)[OFFSET(2)]  as median_salary_annual
    from offers
    group by contract_type
    having count(distinct offer_id) > 10
),

-- 4) Salary by rome x experience group
agg_rome_experience as (
    select
        'rome_experience' as analysis_type,
        cast(null as string)  as region_name,
        cast(null as string)  as dept_name,
        cast(null as string)  as dept_code,
        experience_group,
        cast(null as string)  as contract_type,
        rome_code,
        rome_label,
        cast(null as string)  as skill_label,
        count(distinct offer_id)                            as offer_count,
        avg(salary_annual_mid)                             as avg_salary_annual,
        min(salary_annual_mid)                             as min_salary_annual,
        max(salary_annual_mid)                             as max_salary_annual,
        APPROX_QUANTILES(salary_annual_mid, 4)[OFFSET(2)]  as median_salary_annual
    from offers
    group by experience_group, rome_code, rome_label
    having count(distinct offer_id) > 10
),

-- 5) Salary by ROME category
agg_rome as (
    select
        'rome'          as analysis_type,
        cast(null as string)  as region_name,
        cast(null as string)  as dept_name,
        cast(null as string)  as dept_code,
        cast(null as string)  as experience_group,
        cast(null as string)  as contract_type,
        rome_code,
        rome_label,
        cast(null as string)  as skill_label,
        count(distinct offer_id)                            as offer_count,
        avg(salary_annual_mid)                             as avg_salary_annual,
        min(salary_annual_mid)                             as min_salary_annual,
        max(salary_annual_mid)                             as max_salary_annual,
        APPROX_QUANTILES(salary_annual_mid, 4)[OFFSET(2)]  as median_salary_annual
    from offers
    group by rome_code, rome_label
    having count(distinct offer_id) > 10
),

-- 6) Salary by skill
agg_skill as (
    select
        'skill'         as analysis_type,
        cast(null as string)  as region_name,
        cast(null as string)  as dept_name,
        cast(null as string)  as dept_code,
        cast(null as string)  as experience_group,
        cast(null as string)  as contract_type,
        cast(null as string)  as rome_code,
        cast(null as string)  as rome_label,
        skill_label,
        count(distinct offer_id)                           as offer_count,
        avg(salary_annual_mid)                             as avg_salary_annual,
        min(salary_annual_mid)                             as min_salary_annual,
        max(salary_annual_mid)                             as max_salary_annual,
        APPROX_QUANTILES(salary_annual_mid, 4)[OFFSET(2)]  as median_salary_annual
    from offer_skills
    where skill_label is not null
    group by skill_label
    having count(distinct offer_id) > 10
)

select * from agg_region
union all
select * from agg_experience
union all
select * from agg_contract
union all
select * from agg_rome_experience
union all
select * from agg_rome
union all
select * from agg_skill
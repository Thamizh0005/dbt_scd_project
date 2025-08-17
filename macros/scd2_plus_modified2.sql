-- ================================================================
-- INTEGRATED SCD2+ MACRO - OG BASE WITH MULTIPLE UNIQUE KEY + EMBEDDED SEQUENCE SUPPORT
-- File: macros/scd2_plus_modified.sql
-- ================================================================

{% macro scd2_plus_build_table_sql(config, sql, create_flg=true) %}

    {% set now = run_started_at.strftime("%Y-%m-%d %H:%M:%S") %}

    {# Handle both single unique key and multiple unique keys #}
    {% set unique_key_raw = config['unique_key'] %}
    
    {% if unique_key_raw is string %}
        {# Single unique key #}
        {% set unique_key_list = [unique_key_raw] %}
        {% set unique_key_clause = unique_key_raw %}
    {% else %}
        {# Multiple unique keys #}
        {% set unique_key_list = unique_key_raw %}
        {% set unique_key_clause = unique_key_list | join(', ') %}
    {% endif %}

    {% set updated_at = config['updated_at'] %}
    {% set loaded_at = config['loaded_at']|default(updated_at, true) %}
    {% set check_cols = config['check_cols'] %}
    {% set punch_thru_cols = config['punch_thru_cols'] %}
    {% set update_cols = config['update_cols'] %}
    {% set loaddate = config['loaddate']|default(now, true) %}
    
    {% set scd_id_col_name = config['scd_id_col_name']|default('scd_id', true) %}
    {% set scd_valid_from_col_name = config['scd_valid_from_col_name']|default('valid_from', true) %}
    {% set scd_valid_to_col_name = config['scd_valid_to_col_name']|default('valid_to', true) %}
    {% set scd_curr_fl_col_name = config['scd_curr_fl_col_name']|default('curr_fl', true) %}
    {% set scd_record_version_col_name = config['scd_record_version_col_name']|default('record_version', true) %}
    {% set scd_loaddate_col_name = config['scd_loaddate_col_name']|default('loaddate', true) %}
    {% set scd_updatedate_col_name = config['scd_updatedate_col_name']|default('updatedate', true) %}
    
    {% set scd_valid_from_min_date = config['scd_valid_from_min_date']|default('9999-12-31', true) %}
    {% set scd_valid_to_max_date = config['scd_valid_to_max_date']|default('1900-01-01', true) %}
    
    {% set include_technical_cols = config.get('include_technical_cols', true) %}

    {# INTEGRATED SEQUENCE LOGIC - Extract sequence parameters #}
    {% set sequence_config = config.get('sequence', none) %}
    {% if sequence_config %}
        {% set sequence_name = sequence_config[0] %}      # 'SEQ_CLMS_CLAIM'
        {% set sequence_column = sequence_config[1] %}    # 'CLAIM_ID'  
        {% set sequence_alias = sequence_config[2] %}     # 'CLD'
        {% set schema_prefix = 'SF_BIDM_WORK_TST.SF_DMCLM_TYPE2STAGE' %}
        {% set use_sequence = true %}
    {% else %}
        {% set use_sequence = false %}
    {% endif %}
    
    {# Enhanced: Multiple unique key support for ID and hash generation #}
    {% set scd_id_args = unique_key_list + [updated_at] %}
    {% set scd_id_expr = snapshot_hash_arguments(scd_id_args) %}
    {% set scd_hash_expr = snapshot_hash_arguments(check_cols) %}

    with sbq as 
    ( 
     /*original model select*/
     {{ sql }}
    )
    {% if use_sequence %}
    ,sequence_enhanced_data as
    (
     /*Add sequence logic to business data*/
     select
      *,
      CASE WHEN {{ sequence_alias }}.{{ sequence_column }} IS NULL 
           THEN {{ schema_prefix }}.{{ sequence_name }}.NEXTVAL 
           ELSE {{ sequence_alias }}.{{ sequence_column }} 
      END AS {{ sequence_column }}
     from sbq
    )
    {% endif %} 
    ,dedup_data as
    (
     /*Records with the same unique_key(s) and updated_at but older loaded_at will take precedence*/
     select
      *,
      row_number() over(partition by {{ unique_key_clause }}, {{ updated_at }} order by {{ loaded_at }} desc) rn
     {% if use_sequence %}
     from sequence_enhanced_data
     {% else %}
     from sbq
     {% endif %}
    )
    ,raw_data as 
    (
      /*hash value for all columns where we need to track changes*/
      /*service scd columns which depends on raw data */
      select 
        *,
       {{ scd_hash_expr }} as scd_hash,
       {{ scd_id_expr }} as {{ scd_id_col_name }},        
       {{ updated_at }} as  {{ scd_valid_from_col_name }}
    from dedup_data
    where dedup_data.rn=1
    )    
    ,int_data as 
    (
      /*previous scd_hash*/
      select
       *,
       /*for Update cols: Need a value from the next record even if it is not included in the final dim */
      {% for c in update_cols %} 
       last_value({{ c }}) over(partition by {{ unique_key_clause }}, scd_hash order by {{ updated_at }} rows between unbounded preceding and unbounded following) as last_{{ c }} ,
      {% endfor %}
       lag(scd_hash) over(partition by {{ unique_key_clause }} order by {{ updated_at }}) prev_scd_hash,
       lead(scd_hash) over(partition by {{ unique_key_clause }} order by {{ updated_at }}) next_scd_hash
      from raw_data
    )
    ,data as 
    (
      select
       {{ scd_id_col_name }},  
       {{ scd_valid_from_col_name }},
       {% for key in unique_key_list %}
       {{ key }},
       {% endfor %}
       
       {% if use_sequence %}
       /* Integrated sequence column */
       {{ sequence_column }},
       {% endif %}
       
       /* check cols - Kimball Type II) setting: A new dimension record version is inserted*/
      {% for c in check_cols %} 
       {{ c }}, 
      {% endfor %}
       /* Punch through cols - (Kimbal Type I) setting: These attributes in all the dimension record versions are updated*/
      {% for c in punch_thru_cols %} 
       last_value({{ c }}) over(partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }} rows between unbounded preceding and unbounded following) as {{ c }}, 
      {% endfor %}
       /*Update cols - These attributes in the last dimension record version are updated.*/
      {% for c in update_cols %} 
       case 
         when next_scd_hash=scd_hash then last_{{ c }}
         else {{ c }}
       end as {{ c }}, 
      {% endfor %}
       scd_hash,
       prev_scd_hash,
       next_scd_hash
       from int_data
    )
    ,final_data as
    (  
      select
       {{ scd_id_col_name }},  
       {{ scd_valid_from_col_name }},
       coalesce(lead({{ scd_valid_from_col_name }}) over(partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }}), cast(case when '{{ scd_valid_to_max_date }}'='1900-01-01' then null else '{{ scd_valid_to_max_date }}' end as timestamp)) as {{ scd_valid_to_col_name }},
       row_number() over(partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }}) as {{ scd_record_version_col_name }},
       {% for key in unique_key_list %}
       {{ key }},
       {% endfor %}
       
      {% if use_sequence %}
       {{ sequence_column }},
      {% endif %}
      {% for c in check_cols %} 
       {{ c }}, 
      {% endfor %}
      {% for c in punch_thru_cols %} 
       {{ c }},
      {% endfor %}
      {% for c in update_cols %} 
       {{ c }},
      {% endfor %}       
       cast('{{ loaddate }}' as timestamp) as    {{ scd_loaddate_col_name }},
       cast('{{ loaddate }}' as timestamp) as    {{ scd_updatedate_col_name }},
       scd_hash
      from data
      where coalesce(prev_scd_hash,'~')<>scd_hash
    )

      select
    {% if include_technical_cols %}
       {{ scd_id_col_name }}::varchar(50) as {{ scd_id_col_name }},

    {# The query is used in "create table as select..." and "insert/update" in an existing table #}
    {# scd_valid_from_min_date should be used (if configured) only in "create table as select.."#}
    {% if create_flg %}  
       case
        when {{ scd_record_version_col_name }}=1 then
         cast(case when '{{ scd_valid_from_min_date }}'='9999-12-31' then {{ scd_valid_from_col_name }} else '{{ scd_valid_from_min_date }}' end as timestamp)
        else cast({{ scd_valid_from_col_name }} as timestamp)
       end as {{ scd_valid_from_col_name }},
    {% else %}
        cast({{ scd_valid_from_col_name }} as timestamp) as {{ scd_valid_from_col_name }},
    {% endif %}
       {{ scd_valid_to_col_name }},
       case
        when {{ scd_valid_to_col_name }} is null or {{ scd_valid_to_col_name }} = '9999-12-31'
        then 'Y' else 'N'
        end as {{ scd_curr_fl_col_name }},
       {{ scd_record_version_col_name }}::integer as {{ scd_record_version_col_name }},
    {% endif %}
       {% for key in unique_key_list %}
       {{ key }},
       {% endfor %}
       
      {% if use_sequence %}
       {{ sequence_column }},
      {% endif %}
      {% for c in check_cols %}
       {{ c }}, 
      {% endfor %}
      {% for c in punch_thru_cols %} 
       {{ c }},
      {% endfor %}
      {% for c in update_cols %} 
       {{ c }},
      {% endfor %}       
    {% if include_technical_cols %}
       cast('{{ loaddate }}' as timestamp) as    {{ scd_loaddate_col_name }},
       cast('{{ loaddate }}' as timestamp) as    {{ scd_updatedate_col_name }},
       scd_hash::varchar(50) as scd_hash
    {% else %}
       cast('{{ loaddate }}' as timestamp) as    DM_INSERT_TS,
       cast('{{ loaddate }}' as timestamp) as    DM_UPD_TS
    {% endif %}
      from final_data

{% endmacro %}

{% macro scd2_plus_merge_sql(target, config, sql) %}

    {% set now = modules.datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S") %}

    {# Handle both single and multiple unique keys #}
    {% set unique_key_raw = config['unique_key'] %}
    
    {% if unique_key_raw is string %}
        {% set unique_key_list = [unique_key_raw] %}
        {% set unique_key_clause = unique_key_raw %}
    {% else %}
        {% set unique_key_list = unique_key_raw %}
        {% set unique_key_clause = unique_key_list | join(', ') %}
    {% endif %}

    {# Create WHERE conditions for multiple unique keys #}
    {% set unique_key_join_condition %}
    {% for key in unique_key_list %}
        {{ target }}.{{ key }} = data.{{ key }}
        {%- if not loop.last %} AND {% endif %}
    {% endfor %}
    {% endset %}

    {% set updated_at = config['updated_at'] %}
    {% set loaded_at = config['loaded_at']|default(updated_at, true) %}
    {% set check_cols = config['check_cols'] %}
    {% set punch_thru_cols = config['punch_thru_cols'] %}
    {% set update_cols = config['update_cols'] %}
    {% set loaddate = config['loaddate']|default(now, true) %}
    {% set etl_cycle_id = var('etl_cycle_id', '123') %}
    
    {% set scd_id_col_name = config['scd_id_col_name']|default('scd_id', true) %}
    {% set scd_valid_from_col_name = config['scd_valid_from_col_name']|default('valid_from', true) %}
    {% set scd_valid_to_col_name = config['scd_valid_to_col_name']|default('valid_to', true) %}
    {% set scd_record_version_col_name = config['scd_record_version_col_name']|default('record_version', true) %}
    {% set scd_loaddate_col_name = config['scd_loaddate_col_name']|default('loaddate', true) %}
    {% set scd_updatedate_col_name = config['scd_updatedate_col_name']|default('updatedate', true) %}
    {% set scd_valid_from_min_date = config['scd_valid_from_min_date']|default('9999-12-31', true) %}
    {% set scd_valid_to_max_date = config['scd_valid_to_max_date']|default('1900-01-01', true) %}

    {# INTEGRATED SEQUENCE LOGIC - Extract sequence parameters for merge #}
    {% set sequence_config = config.get('sequence', none) %}
    {% if sequence_config %}
        {% set sequence_name = sequence_config[0] %}      # 'SEQ_CLMS_CLAIM'
        {% set sequence_column = sequence_config[1] %}    # 'CLAIM_ID'  
        {% set sequence_alias = sequence_config[2] %}     # 'CLD'
        {% set schema_prefix = 'SF_BIDM_WORK_TST.SF_DMCLM_TYPE2STAGE' %}
        {% set use_sequence = true %}
    {% else %}
        {% set use_sequence = false %}
    {% endif %}
    
    {# sql to load new data is the same as to create table #}
    {% set new_data_sql = scd2_plus_build_table_sql(config = config, sql = model['compiled_code'], create_flg=false) %}
    
    {% set int_table_name = 'int' ~ '_' ~ this.table ~ '_' ~ invocation_id | replace("-", "_") %}

    /*staging table for only new changed data*/
    create  temporary table {{ int_table_name }} as
    with stg_data as 
    (
      {{ new_data_sql }}
    )    
    ,existing_data as 
    (
    /*-- we need existing data from dim to compare with new add/not add with/without changes --*/
    select
     *
    from  {{ target }} dim
    where ({{ unique_key_clause }}) in (select {{ unique_key_clause }} from stg_data stg)
    )
    ,data as 
    (
      /*1 - new data, not in dim before,  2 new version of existing data in dim for the same id and updated_at date--*/
      select 
       stg.* ,
       case when dim.{{ scd_id_col_name }} is null then 1 else 2 end new_data
      from stg_data stg 
      left outer join existing_data dim 
      on stg.{{ scd_id_col_name }} = dim.{{ scd_id_col_name }}
      union all
       /* existing data for comparison (prev_scd_hash) */
      select 
       *,
       0 new_data 
      from existing_data
    )
      select
       *,
      
       lag(scd_hash) over(partition by {{ unique_key_clause }} order by  {{ scd_valid_from_col_name }} ) prev_scd_hash
       
      from data;

    /*insert new records in the target table */
    insert into {{ target }}
    select 
       {{ scd_id_col_name }},  
       {{ scd_valid_from_col_name }},
       {{ scd_valid_to_col_name }},
       {{ scd_record_version_col_name }},
       {% for key in unique_key_list %}
       {{ key }},
       {% endfor %}
      {% if use_sequence %}
       {{ sequence_column }},
      {% endif %}
      {% for c in check_cols %} 
       {{ c }}, 
      {% endfor %}
      {% for c in punch_thru_cols %} 
       {{ c }},
      {% endfor %}
      {% for c in update_cols %} 
       {{ c }},
      {% endfor %}
       {{ scd_loaddate_col_name }}, 
       {{ scd_updatedate_col_name }},
       scd_hash  
    from {{ int_table_name }}
    where new_data=1 and
            coalesce(prev_scd_hash,'~')<>scd_hash
      order by {{ unique_key_clause }}, {{ scd_updatedate_col_name }};

    /* Update the same version in the target table (duplicates by unique_key and updated_at, but different check_cols) */
    update {{ target }}
    set
    {% if use_sequence %}
     {{ sequence_column }} = data.{{ sequence_column }} ,
    {% endif %}
    {% for c in check_cols %}
     {{ c }} = data.{{ c }} ,
    {% endfor %} 
    {% for c in update_cols %} 
     {{ c }} = data.{{ c }} ,
    {% endfor %}
    {{ scd_updatedate_col_name }} = cast('{{ loaddate }}' as timestamp)
    from {{ int_table_name }} data
    where {{ unique_key_join_condition }} and 
          {{ target }}.{{ scd_id_col_name }} = data.{{ scd_id_col_name }} and
          {{ target }}.scd_hash <> data.scd_hash and 
          data.new_data=2;

    /*----------------Adjusting {{ scd_valid_from_col_name }} - {{ scd_valid_to_col_name }} in a case of backdated transactions*/
    update {{ target }}
    set {{ scd_valid_to_col_name }}=data.{{ scd_valid_to_col_name }},
        {{ scd_record_version_col_name }} = data.{{ scd_record_version_col_name }},
        {{ scd_valid_from_col_name }} = 
        case
        when data.{{ scd_record_version_col_name }}=1 then
         cast(case when '{{ scd_valid_from_min_date }}'='9999-12-31' then data.{{ scd_valid_from_col_name }} else '{{ scd_valid_from_min_date }}' end as timestamp)
        else cast(data.{{ scd_valid_from_col_name }} as timestamp)
       end 
    from (
     select
      {{ unique_key_clause }},
      {{ scd_id_col_name }},
      {{ scd_valid_from_col_name }},
      coalesce(lead({{ scd_valid_from_col_name }}) over (partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }}), cast(case when '{{ scd_valid_to_max_date }}'='1900-01-01' then null else '{{ scd_valid_to_max_date }}' end as timestamp)) as {{ scd_valid_to_col_name }},
      row_number() over(partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }}) as {{ scd_record_version_col_name }}
     from {{ target }} dim
     where ({{ unique_key_clause }}) in (select {{ unique_key_clause }} from {{ target }} where {{ scd_loaddate_col_name }}='{{ loaddate }}')
    ) data
    where {{ unique_key_join_condition }} and 
          {{ target }}.{{ scd_id_col_name }} = data.{{ scd_id_col_name }};

    /* Update existing records with latest values of punch_thru_cols even if a record does not have changes in check_cols */
    /* Punch through cols - (Kimball Type I) setting: These attributes in all the dimension record versions are updated*/
    {% if  punch_thru_cols|length > 0 %}
    update {{ target }}
    set 
    {% for c in punch_thru_cols %} 
     {{ c }} = data.{{ c }} ,
    {% endfor %}
     {{ scd_updatedate_col_name }} = cast('{{ loaddate }}' as timestamp)
    from     (
     select distinct
      {{ unique_key_clause }},     
     {% for c in punch_thru_cols %} 
       last_value({{ c }}) over(partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }} rows between unbounded preceding and unbounded following) as {{ c }} {% if not loop.last %} , {% endif %}
     {% endfor %}
     from {{ int_table_name }}
    ) data
    where {{ unique_key_join_condition }};
    {% endif %}

    /* Update existing last dimension record version with latest values of update_cols even if a record does not have changes in check_cols */
    /* Update cols - These attributes in the last dimension record version are updated.*/   
    {% if  update_cols|length > 0 %}
    update {{ target }}
    set 
    {% for c in update_cols %} 
     {{ c }} = data.{{ c }} ,
    {% endfor %}
      {{ scd_updatedate_col_name }} = cast('{{ loaddate }}' as timestamp)
    from     (
    select distinct
     {{ unique_key_clause }},     
    {% for c in update_cols %} 
      last_value({{ c }}) over(partition by {{ unique_key_clause }} order by {{ scd_valid_from_col_name }} rows between unbounded preceding and unbounded following) as {{ c }} {% if not loop.last %} , {% endif %}
    {% endfor %}
    from {{ int_table_name }}
    ) data
    where {{ unique_key_join_condition }} and
          ({{ target }}.{{ scd_valid_to_col_name }} is null or 
           {{ target }}.{{ scd_valid_to_col_name }}=cast(case when '{{ scd_valid_to_max_date }}'='1900-01-01' then null else '{{ scd_valid_to_max_date }}' end as timestamp));
    {% endif %}

    /* No need in intermediate data table anymore */
    drop table {{ int_table_name }};

{% endmacro %}
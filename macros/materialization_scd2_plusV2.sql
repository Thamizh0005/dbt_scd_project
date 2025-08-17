-- ================================================================
-- INTEGRATED SCD2+ MATERIALIZATION - SUPPORTS MULTIPLE UNIQUE KEYS + EMBEDDED SEQUENCE
-- File: macros/materialization_scd2_plus.sql
-- ================================================================

{% materialization scd2_plus, default %}
    {%- set target_relation = this -%}
    
    -- Setup
    {{ run_hooks(pre_hooks, inside_transaction=false) }}
    -- `BEGIN` happens here in Snowflake
    {{ run_hooks(pre_hooks, inside_transaction=true) }}
    
    {# Enhanced config dictionary with integrated sequence support #}
    {%- set config_dict = {
        'unique_key': config.get('unique_key', 'id'),
        'updated_at': config.get('updated_at', 'updated_at'),
        'loaded_at': config.get('loaded_at', config.get('updated_at', 'updated_at')),
        'check_cols': config.get('check_cols', []),
        'punch_thru_cols': config.get('punch_thru_cols', []),
        'update_cols': config.get('update_cols', []),
        
        -- INTEGRATED SEQUENCE SUPPORT: Single parameter with 3 values
        'sequence': config.get('sequence', none),
        
        'scd_id_col_name': config.get('scd_id_col_name', 'scd_id'),
        'scd_valid_from_col_name': config.get('scd_valid_from_col_name', 'valid_from'),
        'scd_valid_to_col_name': config.get('scd_valid_to_col_name', 'valid_to'),
        'scd_curr_fl_col_name': config.get('scd_curr_fl_col_name', 'curr_fl'),
        'scd_record_version_col_name': config.get('scd_record_version_col_name', 'record_version'),
        'scd_loaddate_col_name': config.get('scd_loaddate_col_name', 'loaddate'),
        'scd_updatedate_col_name': config.get('scd_updatedate_col_name', 'updatedate'),
        'scd_valid_from_min_date': config.get('scd_valid_from_min_date', '9999-12-31'),
        'scd_valid_to_max_date': config.get('scd_valid_to_max_date', '1900-01-01'),
        'include_technical_cols': config.get('include_technical_cols', true)
    } -%}
    
    {% set build_sql = scd2_plus_build_table_sql(config = config_dict, sql = sql, create_flg=true) %}
    
    {% if not target_relation.is_table %}
        -- Initial load: Create table
        {% call statement('main') -%}
            {{ create_table_as(false, target_relation, build_sql) }}
        {%- endcall %}
    {% else %}
        -- Incremental load: Use merge logic
        {% call statement('main') -%}
            {{ scd2_plus_merge_sql(target_relation, config_dict, sql) }}
        {%- endcall %}
    {% endif %}
    
    {{ run_hooks(post_hooks, inside_transaction=true) }}
    -- `COMMIT` happens here in Snowflake
    {{ adapter.commit() }}
    {{ run_hooks(post_hooks, inside_transaction=false) }}
    
    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}

-- ================================================================
-- USAGE EXAMPLES FOR DIFFERENT SCENARIOS
-- ================================================================

/*
EXAMPLE 1: Claims with Integrated Sequence (Your Use Case)
==========================================================
-- models/staging/claims/stage_clms_claim.sql

{{ config(
    materialized='scd2_plus',
    unique_key='CLAIM_NBR',
    updated_at='SRC_TRS_PROC_DT_TIME',
    loaded_at='YAIL_COMPLT_DT_TIME',
    
    -- Integrated sequence: [sequence_name, column_name, table_alias]
    sequence=['SEQ_CLMS_CLAIM', 'CLAIM_ID', 'CLD'],
    
    check_cols=['STATUS_DESC', 'AIA_1_CD', 'INTRNL_CLAIM_TYPE'],
    punch_thru_cols=['EXTERNAL_CLAIM_NBR', 'CREATOR_USER_NM'],
    update_cols=['ETL_CYCLE_ID', 'SendToEDI_Ind'],
    
    scd_valid_from_col_name='DM_EFF_TS',
    scd_valid_to_col_name='DM_EXP_TS',
    scd_curr_fl_col_name='CUR_IND',
    scd_record_version_col_name='CLAIM_VERSION',
    scd_loaddate_col_name='DM_INSERT_TS',
    scd_updatedate_col_name='DM_UPD_TS',
    scd_valid_from_min_date='1900-01-01',
    scd_valid_to_max_date='9999-12-31',
    include_technical_cols=false,
    
    pre_hook="DELETE FROM {{ this }} WHERE DM_INSERT_TS::DATE = CURRENT_DATE"
) }}

-- Your business SQL here (no manual sequence calls needed!)
SELECT DISTINCT
    CLD.CLAIM_NBR,
    CLD.STATUS_DESC,
    CLD.AIA_1_CD,
    -- ... rest of your business columns
FROM {{ ref('source_table') }} CLD
WHERE CLD.LOAD_RECORD_IND <> 0

==========================================================

EXAMPLE 2: Multiple Unique Keys with Sequence
==========================================================
{{ config(
    materialized='scd2_plus',
    unique_key=['CLAIM_NBR', 'SRC_NM'],          -- Multiple keys
    sequence=['SEQ_POLICY_DIM', 'POLICY_ID', 'POL'],
    check_cols=['STATUS', 'TYPE'],
    -- ... other config
) }}

==========================================================

EXAMPLE 3: Single Unique Key without Sequence
==========================================================
{{ config(
    materialized='scd2_plus',
    unique_key='CUSTOMER_ID',
    updated_at='LAST_MODIFIED_DATE',
    check_cols=['STATUS', 'ADDRESS', 'PHONE'],
    -- No sequence parameter = no automatic sequence generation
    -- ... other config
) }}

==========================================================

EXAMPLE 4: Custom Column Names (Enterprise Style)
==========================================================
{{ config(
    materialized='scd2_plus',
    unique_key='CLAIM_NBR',
    sequence=['SEQ_CLAIMS', 'CLAIM_ID', 'C'],
    
    -- Custom SCD2 column names
    scd_id_col_name='CLAIM_DIM_ID',
    scd_valid_from_col_name='EFFECTIVE_DATE',
    scd_valid_to_col_name='EXPIRATION_DATE', 
    scd_curr_fl_col_name='CURRENT_FLAG',
    scd_record_version_col_name='VERSION_NUMBER',
    scd_loaddate_col_name='LOAD_TIMESTAMP',
    scd_updatedate_col_name='UPDATE_TIMESTAMP',
    
    include_technical_cols=true
) }}
*/

-- ================================================================
-- MATERIALIZATION FEATURES
-- ================================================================

/*
✅ INTEGRATED SEQUENCE SUPPORT
   - Single 'sequence' parameter: ['SEQ_NAME', 'COLUMN_NAME', 'ALIAS']
   - Automatic CASE WHEN NULL THEN NEXTVAL logic
   - No manual sequence macro calls needed

✅ MULTIPLE UNIQUE KEY SUPPORT  
   - Single key: unique_key='CLAIM_NBR'
   - Multiple keys: unique_key=['CLAIM_NBR', 'SRC_NM', 'POLICY_ID']
   - Dynamic partitioning and join logic

✅ INCREMENTAL PROCESSING
   - First run: CREATE TABLE with full data
   - Subsequent runs: MERGE logic (inserts + updates)
   - Handles late-arriving and out-of-order data

✅ FLEXIBLE COLUMN NAMING
   - Customize all SCD2 framework column names
   - Support enterprise naming conventions
   - Business-friendly output options

✅ COMPREHENSIVE SCD2 LOGIC
   - Type 1 (punch_thru_cols): Update all versions
   - Type 2 (check_cols): Create new versions  
   - Type 3 (update_cols): Update current only
   - Precise change detection with hash logic

✅ ENTERPRISE FEATURES
   - Pre/post hook support
   - Transaction management
   - Error handling
   - Performance optimization
*/
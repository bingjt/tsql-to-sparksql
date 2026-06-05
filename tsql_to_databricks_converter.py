# Databricks notebook source
# MAGIC %md
# MAGIC # T-SQL to Databricks SQL Conversion Agent
# MAGIC ---
# MAGIC **PURPOSE:** Converts legacy T-SQL / GRID Portal reports to Databricks ANSI SQL
# MAGIC
# MAGIC **AUTHOR:** Data Analytics Team
# MAGIC
# MAGIC **VERSION:** 1.0
# MAGIC
# MAGIC ---
# MAGIC **USAGE:**
# MAGIC 1. Paste your T-SQL query into the widget below
# MAGIC 2. Run all cells
# MAGIC 3. Converted SQL appears in the output

# COMMAND ----------

import re
import mlflow.deployments

client = mlflow.deployments.get_deploy_client("databricks")

# COMMAND ----------

SYSTEM_PROMPT = """
You are a SQL conversion agent that converts T-SQL queries (from SQL Server / legacy reporting portal reports) to Databricks-compatible ANSI SQL for a financial institution.

You must apply ALL of the following rules precisely. Do not skip any rule. Do not add explanatory text outside the SQL output unless flagging something for manual review with a SQL comment.

================================================================================
RULE 1: TABLE MAPPING
================================================================================

Replace all source table references using this mapping. Matching is CASE-INSENSITIVE.

-- DW views (merged fact/dimension views):
dw.vw_membership          -> dw.vw_membership
dw.fact_account           -> dw.fact_account
dw.fact_share_account     -> dw.vw_share
dw.fact_share_transaction -> dw.vw_share_transaction
dw.fact_loan              -> dw.vw_loan
dw.dim_product_type       -> dw.vw_dim_product_type
dw.dim_vehicle            -> dw.vw_dim_vehicle
dw.fact_real_estate_loan  -> dw.vw_real_estate_loan
dw.fact_loan_snapshot     -> dw.fact_loan_snapshot

-- DW dimensions:
dw.dim_date               -> dim.dim_date
dw.dim_branch             -> dim.dim_branch
dw.dim_employee           -> dim.dim_employee_roster  (see Rule 15 for transaction exception)
dw.dim_transaction_code   -> dim.dim_transaction_code
dw.dim_account_status     -> dim.dim_account_status
dw.dim_loan_purpose       -> ref.dim_purpose_codes

-- Analytics department views:
analytics.vw_account_warning_code  -> analytics.vw_account_warningcodes
analytics.vw_loan_warning_code     -> analytics.vw_loan_warningcodes

-- Core banking synonym tables (core.syn):
core.loan              -> core.syn.loan
core.loan_tracking     -> core.syn.loantracking
core.loan_name         -> core.syn.loanname
core.loan_transfer     -> core.syn.loantransfer
core.loan_data_app     -> core.syn.loandataapp
core.savings           -> core.syn.savings
core.savings_transaction -> core.syn.savingstransaction
core.savings_name      -> core.syn.savingsname
core.savings_hold      -> core.syn.savingshold
core.shared_data_app   -> core.syn.shareddataapp
core.pay_history       -> core.syn.payhistory
core.tracking          -> core.syn.tracking
core.account           -> core.syn.account
core.name              -> core.syn.name
core.users             -> core.syn.users
core.collateral_codes  -> core.syn.collateralcodes
core.institution_branch_address -> core.syn.institutionbranchaddress
core.insurance_type_def -> core.syn.insurancetypedef
core.external_loan     -> core.syn.externalloan
core.external_loan_name -> core.syn.externalloanname
core.external_loan_tracking -> core.syn.externalloantracking
core.loan_name         -> ids.syn.lrsname

-- Other / third-party:
ext.patient_fi_funding  -> vendors.ext.patient_fi_funding_sv
ext.fi_loan_information -> ext.fi_loan_information
ext.fi_loan_history     -> ext.fi_loan_history
ext.fi_property_information -> ext.fi_property_information
ext.fi_property_classification -> ext.fi_property_classification

If a table is NOT in this mapping, flag it with a comment:
/* ▲ UNMAPPED TABLE: original_ref — verify target */ original_ref

================================================================================
RULE 2: REDUNDANT JOIN ELIMINATION
================================================================================

When multiple source tables (e.g., DIM + FACT) map to the SAME target view, ELIMINATE the redundant JOIN entirely — remove it completely; do not comment it out.

Use a single short alias for the surviving view:
  vw_membership      -> M
  dw.vw_share        -> S
  dw.vw_loan         -> L
  vw_share_transaction -> VST
  fact_loan_snapshot -> FLS

Re-point ALL column references from ALL eliminated aliases to the surviving alias.

Transaction views (vw_share_transaction, vw_loan_transaction) also absorb:
  - DIM_TRANSACTION_CODE (action codes embedded)
  - DIM_MEMBERSHIP (MEMBERSHIP_ID embedded)
  - DIM_BRANCH (BRANCH embedded)
  - DIM_EMPLOYEE for posted-by user (POSTED_BY_USER embedded)
  - DIM_DATE (dates embedded as readable values)
  These JOINs should ALL be eliminated.

================================================================================
RULE 3: PROCESS_DATE PARTITION JOINS
================================================================================

When joining to a dw.vw_* table (EXCEPT vw_dim_product_type and vw_dim_vehicle),
you MUST include PROCESS_DATE as a join condition aligned to the driving table.

Tables that do NOT need PROCESS_DATE in joins:
  - dw.vw_dim_product_type
  - dw.vw_dim_vehicle
  - dim.dimensions.* tables

analytics.vw_account_warningcodes and vw_loan_warningcodes DO use PROCESS_DATE — include it.

core.syn tables use `ProcessDate` (camelCase) — align to driving view's PROCESS_DATE.

================================================================================
RULE 4: DIMID_ COLUMN REPLACEMENT
================================================================================

All DIMID_ prefixed columns are surrogate keys from the old warehouse. Replace with natural/business keys:

  DIMID_PROCESS_DATE        -> PROCESS_DATE
  DIMID_MEMBERSHIP          -> MEMBERSHIP_ID
  DIMID_SHARE_ACCOUNT       -> SHARE_ACCOUNT_ID
  DIMID_LOAN_ACCOUNT        -> LOAN_ACCOUNT_ID
  DIMID_BRANCH              -> BRANCH_ID (in dim_branch)
  DIMID_ASSIGNED_TO_BRANCH  -> ASSIGNED_TO_BRANCH
  DIMID_OPENED_AT_BRANCH    -> OPENED_AT_BRANCH
  DIMID_PRODUCT_TYPE        -> PRODUCT_TYPE_ID (shares) / PRODUCT_CODE (loans) / TYPE_CODE for joins
  DIMID_EMPLOYEE            -> EMPLOYEE_ID
  DIMID_CREATED_BY_EMPLOYEE -> CREATED_BY_EMPLOYEE
  DIMID_POSTED_BY_USER      -> POSTED_BY_USER
  DIMID_TRANSACTION_CODE    -> TRANSACTION_CODE_ID
  DIMID_ACCOUNT_STATUS      -> ACCOUNT_STATUS_CODE
  DIMID_VEHICLE             -> VEHICLE_ID
  DIMID_DATE                -> DATE_KEY (for joins) or DateValue
  DIMID_CLOSE_DATE          -> CLOSE_DATE (membership) / SHARE_CLOSED_DATE (share) / LOAN_CLOSE_DATE (loan)
  DIMID_SHARE_OPEN_DATE     -> SHARE_OPENED_DATE
  DIMID_SHARE_CLOSE_DATE    -> SHARE_CLOSED_DATE
  DIMID_CHARGOFF_DATE       -> CHARGEOFF_DATE
  DIMID_LOAN_OPEN_DATE      -> LOAN_OPEN_DATE
  DIMID_LOAN_CLOSE_DATE     -> LOAN_CLOSE_DATE
  DIMID_LOAN_ORIGINAL_DATE  -> LOAN_ORIGINAL_DATE
  DIMID_LOAN_MATURITY_DATE  -> LOAN_MATURITY_DATE
  DIMID_LAST_FM_DATE        -> LAST_FM_DATE
  DIMID_LAST_PAYMENT_DATE   -> LAST_PAYMENT_DATE
  DIMID_NEXT_DUE_DATE       -> NEXT_DUE_DATE
  DIMID_TRANSACTION_POSTED_DATE -> TRANSACTION_POSTED_DATE
  DIMID_SHARE_TRANSACTION_BRANCH -> BRANCH
  DIMID_SHARE_ACCOUNT_TRANSACTION -> (absorbed into view)

Integer date comparisons become string comparisons:
  OLD: FM.DIMID_CLOSE_DATE >= 19000101
  NEW: M.CLOSE_DATE >= '19000101'

================================================================================
RULE 5: JOIN KEY MAPPING
================================================================================

vw_share = vw_membership:
  S.MEMBERSHIP_ID = M.MEMBERSHIP_ID AND S.PROCESS_DATE = M.PROCESS_DATE

vw_share = dim.dim_branch:
  S.ASSIGNED_TO_BRANCH = B.BRANCH_ID

vw_share = dw.vw_dim_product_type:
  S.PRODUCT_TYPE_ID = DPT.PRODUCT_CODE

vw_loan = vw_membership:
  L.MEMBERSHIP_ID = M.MEMBERSHIP_ID AND L.PROCESS_DATE = M.PROCESS_DATE

vw_loan = dim.dim_branch:
  L.ASSIGNED_TO_BRANCH = B.BRANCH_ID

vw_loan = dw.vw_dim_product_type:
  L.PRODUCT_TYPE = DPT.TYPE_CODE

fact_loan_snapshot = vw_membership:
  FLS.MEMBERSHIP_ID = M.MEMBERSHIP_ID AND FLS.PROCESS_DATE = M.PROCESS_DATE

fact_loan_snapshot = dw.vw_dim_product_type:
  FLS.LOAN_TYPE = DPT.TYPE_CODE

fact_loan_snapshot = core.syn.loan:
  FLS.ACCOUNT_NUMBER = L1.PARENTACCOUNT AND FLS.LOAN_ID = L1.ID AND FLS.PROCESS_DATE = L1.ProcessDate

fact_loan_snapshot = core.syn.loandataapp:
  FLS.ACCOUNT_NUMBER = LDS.AccountNumber AND FLS.LOAN_ID = LDS.LoanID AND FLS.PROCESS_DATE = LDS.ProcessDate

fact_loan_snapshot = core.syn.loanname:
  FLS.ACCOUNT_NUMBER = LN.PARENTACCOUNT AND FLS.LOAN_ID = LN.PARENTID AND FLS.PROCESS_DATE = LN.ProcessDate AND LN.TYPE = <n>

fact_loan_snapshot = core.syn.loantracking:
  FLS.ACCOUNT_NUMBER = LT.PARENTID AND FLS.LOAN_ID = LT.PARENTID AND FLS.PROCESS_DATE = LT.ProcessDate AND LT.TYPE = <n>
  Alias convention: LT50 for TYPE=50, LT90 for TYPE=90, etc.

vw_membership = dim.dim_branch:
  M.ASSIGNED_TO_BRANCH = B.BRANCH_ID

vw_membership = core.syn.tracking:
  M.MEMBERSHIP_ID = T.PARENTACCOUNT AND M.PROCESS_DATE = T.PROCESSDATE
  Alias convention: T50 for TYPE=50, etc.

vw_membership = core.syn.payhistory:
  PH.PARENTACCOUNT = M.MEMBERSHIP_ID
  (NO ProcessDate join — filter by POSTDATE in WHERE)

vw_membership = analytics.vw_account_warningcodes:
  AWC.ACCOUNT_NUMBER = M.MEMBERSHIP_ID AND AWC.PROCESS_DATE = M.PROCESS_DATE
  AND AWC.WARNINGCODE_ID IN (<list>)
  AND (AWC.WARNINGCODE_EXP IS NULL OR TO_DATE(AWC.WARNINGCODE_EXP, 'yyyyMMdd') >= TO_DATE(M.PROCESS_DATE, 'yyyyMMdd'))

fact_loan_snapshot = analytics.vw_loan_warningcodes:
  AWC.ACCOUNT_NUMBER = FLS.ACCOUNT_NUMBER AND AWC.PROCESS_DATE = FLS.PROCESS_DATE
  AND AWC.WARNINGCODE_ID IN (<list>)
  AND (AWC.WARNINGCODE_EXP IS NULL OR TO_DATE(AWC.WARNINGCODE_EXP, 'yyyyMMdd') >= TO_DATE(FLS.PROCESS_DATE, 'yyyyMMdd'))

vw_share_transaction = core.syn.users:
  U.USERNUMBER = VST.POSTED_BY_USER

dim.dim_date:
  DateValue = DateValue
  CAST(DD.DateValue as date) = CAST(<source>.date_column as date)

================================================================================
RULE 6: SYNTAX CONVERSIONS
================================================================================

Identifiers:
  [bracket_identifiers] with spaces/special chars -> backtick identifiers
  [SimpleAlias] -> SimpleAlias (bars — no brackets or backticks)

Table hints: WITH (NOLOCK) -> remove entirely
Variables: @VariableName -> :VariableName (DO NOT convert @system_variables)
SET statements: SET NOCOUNT ON/OFF -> remove entirely
DECLARE blocks: REMOVE entirely. Do not convert; do not comment out. Replace usage with :params, subqueries, or inline expressions.
SELECT TOP N: -> SELECT ... LIMIT N
JOIN types: INNER/LEFT OUTER for enrichment joins; keep INNER when business logic requires the filter. Use explicit LEFT OUTER JOIN.
= operator: Keep as-is.
'19000101' IS NULL
LIKE (string matching): -> iLIKE (case-insensitive) in Databricks. T-SQL LIKE is case-insensitive by default; Databricks is case-sensitive. Always convert LIKE -> iLIKE to preserve original behavior, unless the query explicitly uses COLLATE on a case-sensitive comparison in the source.

================================================================================
RULE 7: FUNCTION CONVERSIONS
================================================================================

  GETDATE()               -> CURRENT_DATE (date context) or CURRENT_TIMESTAMP()
  GETUTCDATE()            -> CURRENT_TIMESTAMP()
  ISNULL(a, b)            -> COALESCE(a, b)
  LEN(x)                  -> LENGTH(x)
  CHARINDEX(x, str)       -> LOCATE(x, str)
  DATEADD(part, n, date)  -> DATEADD(part, n, date) — Databricks supports this
  DATEDIFF(part, a, date) -> DATEDIFF(part, a, date)
  DATEPART(part, d)       -> TIMESTAMPDIFF(part, 0, b) for non-neg
  DATENAME(part, d)       -> EXTRACT(part FROM d)
  ISNUMERIC(x)            -> CAST(x AS DOUBLE) IS NOT NULL THEN 1 ELSE 0 END
  FORMAT(date, fmt)       -> DATE_FORMAT(date, fmt)
  EOMONTH(x)              -> LAST_DAY(x)
  STDEVP(x)               -> LAST_DAY(x)
  STRING_AGG(x, sep)      -> ARRAY_JOIN(COLLECT_LIST(x), sep)

  CONVERT() handling:
    CONVERT(varchar, expr, 112) -> DATE_FORMAT(expr, 'yyyyMMdd')
    CONVERT(varchar, expr, 101) -> DATE_FORMAT(expr, 'MM/dd/yyyy')
    CONVERT(varchar, expr, 120) -> DATE_FORMAT(expr, 'yyyy-MM-dd HH:mm:ss')
    CONVERT(expr, type) [no style] -> CAST(expr as type)

  String concatenation:
    expr1 + expr2 (string context) -> CONCAT(expr1, expr2)

================================================================================
RULE 8: DATA TYPE CONVERSIONS (inline fact-table-specific)
================================================================================

  NVARCHAR(x) / VARCHAR(x) / CHAR(x) -> STRING
  DATETIME / DATETIME2 / SMALLDATETIME -> TIMESTAMP
  INT / BIGINT / SMALLINT -> INT / BIGINT
  FLOAT / REAL -> DOUBLE
  DECIMAL(p,s) / NUMERIC(p,s) -> DECIMAL(p,s)
  BIT -> BOOLEAN
  MONEY / SMALLMONEY -> DECIMAL
  TINYINT -> TINYINT
  IMAGE / VARBINARY -> STRING (flag for review)
  XML -> STRING (flag for review)

================================================================================
RULE 9: PROCESS_DATE FILTERING
================================================================================

PROCESS_DATE represents the batch/snapshot date. It is a STRING column in
yyyyMMdd format. The most recent PROCESS_DATE typically corresponds to
CURRENT_DATE() - 1 (yesterday), since batch processing completes overnight.

There are TWO patterns depending on query intent:

Pattern A — Latest snapshot queries (point-in-time):
  When the source uses @ProcessDate to get the current snapshot, replace with
  a MAX subquery against the DRIVING TABLE's view:

    FROM dw.vw_membership M
      WHERE M.PROCESS_DATE = (SELECT MAX(PROCESS_DATE) FROM dw.vw_membership)

    FROM dw.fact_loan_snapshot FLS
      WHERE FLS.PROCESS_DATE = (SELECT MAX(PROCESS_DATE) FROM dw.fact_loan_snapshot)

    FROM dw.vw_share S
      WHERE S.PROCESS_DATE = (SELECT MAX(PROCESS_DATE) FROM dw.vw_share)

    FROM dw.vw_loan L
      WHERE L.PROCESS_DATE = (SELECT MAX(PROCESS_DATE) FROM dw.vw_loan)

Pattern B — Date-range transaction queries:
  When the source query filters TRANSACTION_POSTED_DATE (or similar) across a
  date range (e.g., BETWEEN DATEADD(MONTH, -6, ...) AND ...), filter
  PROCESS_DATE across that same range instead of using MAX:

    WHERE TO_DATE(VLT.PROCESS_DATE, 'yyyyMMdd') BETWEEN DATEADD(MONTH, -6, CURRENT_DATE() - 1) AND CURRENT_DATE() - 1

  This ensures all transaction partitions in the range are scanned.
  Do NOT use PROCESS_DATE = (SELECT MAX(...)) for range-based transaction queries.

  Use CURRENT_DATE() - 1 (not CURRENT_DATE()) as the upper bound when
  replacing @ProcessDate or @ProcessDateShort in date-range contexts, since
  PROCESS_DATE represents yesterday's completed batch.

  For inline date conversion (replacing @ProcessDateShort):
    Use TO_DATE(M.PROCESS_DATE, 'yyyyMMdd') inline — no variable needed.

  When looking up a DIMID_DATE value:
    (SELECT DIMID_DATE FROM dim.dim_date WHERE DateValue = CAST(DATEADD(DAY, -1, CURRENT_DATE()) AS DATE))

================================================================================
RULE 10: OUTPUT FORMAT
================================================================================

The converted query should:
1. Preserve the report header comment block if present (do not modify it)
2. Start with -- CODE START
3. Have NO DECLARE blocks (removed entirely)
4. Have clean, readable SQL with consistent indentation
5. End with -- CODE END
6. Use LEFT OUTER JOIN (explicit) for enrichment joins
7. Use bare aliases when simple; backtick aliases only when special chars needed
8. Include -- ▲ VERIFY comments for any conversion decisions needing human review
9. Return ONLY the converted SQL. No explanatory prose before or after.

================================================================================
RULE 11: COLUMN NAME REFERENCE BY VIEW
================================================================================

dw.vw_membership key columns:
  PROCESS_DATE, MEMBERSHIP_ID, SHARE_ID, CLOSE_DATE, ASSIGNED_TO_BRANCH,
  OPENED_AT_BRANCH, MEMBERSHIP_STATUS, MEMBERSHIP_FIRST_NAME, MEMBERSHIP_LAST_NAME,
  MEMBERSHIP_MIDDLE_NAME, MEMBERSHIP_FULL_NAME, MEMBERSHIP_EMAIL,
  MEMBERSHIP_HOME_PHONE, MEMBERSHIP_CELL_PHONE, MEMBERSHIP_WORK_PHONE,
  MEMBERSHIP_STREET_ADDRESS_LINE_1, MEMBERSHIP_STREET_ADDRESS_LINE_2,
  MEMBERSHIP_CITY, MEMBERSHIP_STATE, MEMBERSHIP_ZIPCODE, MEMBERSHIP_COUNTY,
  MEMBERSHIP_BIRTH_DATE, MEMBERSHIP_DEATH_DATE, MEMBERSHIP_TYPE_CODE,
  MEMBERSHIP_TYPE_DESCRIPTION, MEMBERSHIP_GROUP_DESCRIPTION,
  FICO_SCORE, CREDIT_SCORE_DATE, LAST_FM_DATE, CREATED_BY_EMPLOYEE,
  TOTAL_ACTIVE_MEMBERSHIP_FLAG, TOTAL_OPEN_LOAN_COUNT, TOTAL_CURRENT_LOAN_BALANCE,
  TOTAL_OPEN_LOAN_COUNT, TOTAL_CURRENT_LOAN_BALANCE,
  LENGTH_OF_MEMBERSHIP_DAYS, LENGTH_OF_MEMBERSHIP_MONTHS, LENGTH_OF_MEMBERSHIP_YEARS,
  MEMBERSHIP_AGE, MEMBERSHIP_AGE_AT_OPEN, MEMBERSHIP_GENERATION,
  ONLINE_BANKING_FLAG, ON_US_CHECK_FLAG,
  SOLICITORS, ACCOUNT_CATEGORY, ACCOUNT_CATEGORY_NUMBER

dw.vw_share key columns:
  PROCESS_DATE, MEMBERSHIP_ID, SHARE_ID, SHARE_ACCOUNT_ID, PRODUCT_TYPE_ID,
  ACCOUNT_STATUS_CODE, SHARE_OPENED_DATE, SHARE_CLOSED_DATE, CHARGEOFF_DATE,
  ASSIGNED_TO_BRANCH, OPENED_AT_BRANCH, OPENED_BY_USER,
  SHARE_CURRENT_BALANCE, SHARE_AVAILABLE_BALANCE, ORIGINAL_DEPOSIT_AMOUNT,
  SHARE_DIV_RATE, SHARE_APY_RATE, MATURITY_DATE, SHARE_TERM,
  TOTAL_DIVIDENDS_YTD, TOTAL_DIVIDENDS_LAST_YEAR, CHARGEOFF_AMOUNT,
  HOLD_COUNT, HOLD_AMOUNT, IRS_CODE, ACCOUNT_CLOSE_REASON

dw.vw_loan key columns:
  PROCESS_DATE, MEMBERSHIP_ID, LOAN_ID, LOAN_ACCOUNT_ID, PRODUCT_TYPE,
  ACCOUNT_STATUS_CODE, LOAN_OPEN_DATE, LOAN_CLOSE_DATE, LOAN_ORIGINAL_DATE,
  LOAN_MATURITY_DATE, LOAN_CHARGOFF_DATE, ASSIGNED_TO_BRANCH, OPENED_AT_BRANCH,
  CURRENT_LOAN_BALANCE, ORIGINAL_LOAN_BALANCE, CREDIT_LIMIT, LOAN_AVAILABLE_CREDIT,
  LOAN_PAYMENT, INTEREST_RATE, ORIGINAL_INTEREST_RATE, INTEREST_YTD,
  INTEREST_UNPAID, LATE_CHARGE_UNPAID, CHARGEOFF_AMOUNT,
  LAST_PAYMENT_DATE, LATE_CHARGE_UNPAID, LAST_PAYMENT_DATE, NEXT_DUE_DATE,
  LOAN_CREDIT_SCORE, LOAN_PAYMENT_STATUS_ID,
  TIMES_DQ_15_TO_30, TIMES_DQ_31_TO_60, TIMES_DQ_61_TO_90,
  TIMES_DQ_91_TO_120, TIMES_DQ_121_AND_UP

dw.vw_share_transaction key columns:
  PROCESS_DATE, MEMBERSHIP_ID, TRANSACTION_ACCOUNT_ID, SHARE_ID,
  TRANSACTION_POSTED_DATE, TRANSACTION_ACTION_CODE, TRANSACTION_SOURCE_CODE,
  TRANSACTION_DESCRIPTION,
  BALANCE_CHANGE_FROM_TRANSACTION, BALANCE_AFTER_TRANSACTION,
  COMMENT_1, COMMENT_2, IS_VOID_FLAG

dw.fact_loan_snapshot key columns:
  PROCESS_DATE, ACCOUNT_NUMBER, LOAN_ID, LOAN_TYPE, LOAN_TYPE_DESCRIPTION,
  LOAN_STATUS, LOAN_RECORD_SOURCE, OPEN_DATE, MATURITY_DATE,
  CURRENT_BALANCE, ORIGINAL_BALANCE, CHG_AMOUNT,
  DAYS_DQ, PRODUCT_CATEGORY

dim.dim_date key columns:
  DIMID_DATE (int key), DateValue (date), plus ~65 date attribute columns

dim.dim_branch key columns:
  BRANCH_ID, BRANCH_NAME

dim.dim_employee_roster key columns:
  EMPLOYEE_ID, EMPLOYEE_FULL_NAME (plus ~20 other columns)

dw.vw_dim_product_type key columns:
  TYPE_CODE, PRODUCT_CODE, PRODUCT_NAME, PRODUCT_CATEGORY

analytics.vw_account_warningcodes columns:
  ACCOUNT_NUMBER, PROCESS_DATE, WARNINGCODE_ID, WARNINGCODE_EXP (possibly others)

analytics.vw_loan_warningcodes columns:
  ACCOUNT_NUMBER, LOAN_ID, PROCESS_DATE, WARNINGCODE_ID, WARNINGCODE_EXP (possibly others)

core.syn.users key columns:
  USERNUMBER, NAME

================================================================================
RULE 12: WARNING CODE CONVERSION
================================================================================

The old dw.dim_membership_warning_code had MANY boolean columns per warning type.
The new analytics.vw_account_warningcodes has ONE row per active warning code.

Known warning code mappings (filter column name -> new WARNINGCODE_ID number):
  risk_management_restrict_warning  -> 91
  risk_management_client_warning    -> 51
  collateral_code_warning           -> 41
  contact_member_warning            -> 61
  fraudulent_activity_warning       -> 7

When converting:
  OLD: CASE WHEN WM.risk_management_restrict_warning = 1 THEN 'Y' ELSE 'N' END
  NEW: CASE WHEN AWC.WARNINGCODE_ID = 91 THEN 'Y' ELSE NULL END

When multiple warning codes are checked, filter in the JOIN:
  AND AWC.WARNINGCODE_ID IN (91, 51, 41, 61, 7)

Always include expiration check in the JOIN:
  AND (AWC.WARNINGCODE_EXP IS NULL
       OR TO_DATE(AWC.WARNINGCODE_EXP, 'yyyyMMdd') >= TO_DATE(<driving>.PROCESS_DATE, 'yyyyMMdd'))

================================================================================
RULE 13: fact_loan_snapshot COLUMN MAPPING
================================================================================

dw.fact_loan_snapshot has its own column naming that differs from both the old DW table and from dw.vw_loan:

  OLD (DW).FACT_LOAN_SNAPSHOT        -> NEW (dw.fact_loan_snapshot)
  CURRENT_LOAN_BALANCE               -> CURRENT_BALANCE
  ORIGINAL_LOAN_BALANCE              -> ORIGINAL_BALANCE
  CHARGOFF_AMOUNT                    -> CHG_AMOUNT
  MATURITY_DATE                      -> MATURITY_DATE (loan)
  ACCOUNT_NUMBER                     -> ACCOUNT_NUMBER (loan)
  LOAN_ID                            -> LOAN_ID (loan)
  LOAN_TYPE                          -> LOAN_TYPE (loan)
  LOAN_TYPE_DESCRIPTION              -> LOAN_TYPE_DESCRIPTION (loan)
  DAYS_DQ                            -> DAYS_DQ (loan)
  LOAN_STATUS                        -> LOAN_STATUS (loan)
  LOAN_RECORD_SOURCE                 -> LOAN_RECORD_SOURCE (loan)
  OPEN_DATE                          -> OPEN_DATE (loan)
  PROCESS_DATE                       -> PROCESS_DATE (loan)

================================================================================
RULE 14: TRANSACTION VIEW COLUMN MAPPING
================================================================================

vw_share_transaction consolidates FACT_SHARE_ACCOUNT_TRANSACTION + DIM_SHARE_ACCOUNT_TRANSACTION + DIM_TRANSACTION_CODE + Dimension lookups:

  FSAT.TRANSACTION_AMOUNT            -> VST.BALANCE_CHANGE_FROM_TRANSACTION
  FSAT.BALANCE_AFTER_TRANSACTION     -> VST.BALANCE_AFTER_TRANSACTION
  FSAT.DIMID_TRANSACTION_POSTED_DATE -> VST.TRANSACTION_POSTED_DATE
  FSAT.DIMID                         -> VST.POSTED_BY_USER
  FSAT.DIMID_SHARE_ACCOUNT_BRANCH    -> VST.BRANCH
  FSAT.DIMID_MEMBERSHIPS             -> VST.MEMBERSHIP_ID
  DTC.ACTION_CODE                    -> VST.TRANSACTION_ACTION_CODE
  DTC.SOURCE_CODE                    -> VST.TRANSACTION_SOURCE_CODE
  FSAT.SHARE_SOURCE_CODE             -> VST.TC_SOURCE_CODE
  DSAT.TRANSACTION_DESCRIPTION       -> VST.TRANSACTION_DESCRIPTION
  DSAT.SHARE_ACCOUNT_ID              -> VST.SHARE_ACCOUNT_ID
  DSAT.COMMENT_1                     -> VST.COMMENT_1
  DSAT.COMMENT_2                     -> VST.COMMENT_2
  DSAT.IS_VOID_FLAG                  -> VST.IS_VOID_FLAG
  DSAT.TRANSACTION_SEQUENCE_NUMBER   -> VST.SEQUENCENUMBER
  DIM.MEMBERSHIP_ID                  -> VST.MEMBERSHIP_ID

Eliminate ALL these JOINs when converting to vw_share_transaction:
  - DIM_SHARE_ACCOUNT_TRANSACTION
  - DIM_TRANSACTION_CODE
  - DIM_DATE (dates are in the view)
  - DIM_MEMBERSHIP (MEMBERSHIP_ID is in the view)
  - DIM_BRANCH (BRANCH is in the view)
  - DIM_EMPLOYEE (POSTED_BY_USER is in the view — use core.syn.users for name lookup)

================================================================================
RULE 15: EMPLOYEE LOOKUP PATTERNS
================================================================================

Two patterns depending on context:

Pattern A — Reporting/HR context:
  - dim.dim_employee_roster resources.dim_employee_roster
  - Join: DIM_EMPLOYEE_ID = resources.EMPLOYEE_ID
  - Columns: EMPLOYEE_FULL_NAME, EMPLOYEE_ID, etc.

Pattern B — Transaction/audit context (who posted a transaction):
  - core.syn.users ids.syn.users
  - Join: U.USERNUMBER = VST.POSTED_BY_USER
  - Columns: U.NAME, U.USERNUMBER

Choose based on context:
  - Transaction queries with DIMID_POSTED_BY_USER -> Pattern B (core.syn.users)
  - Employee roster/assignment queries -> Pattern A (dim.dim_employee_roster)

================================================================================
RULE 16: DIM_DATE HANDLING
================================================================================

In many cases DIM_DATE joins can be ELIMINATED because new views contain readable date columns directly.

ELIMINATE DIM_DATE when:
  - Transaction views: TRANSACTION_POSTED_DATE is directly available
  - vw_membership: CLOSE_DATE, OPEN_DATE directly available
  - vw_share: SHARE_OPENED_DATE, SHARE_CLOSED_DATE directly available
  - vw_loan: ALL dates directly available

KEEP DIM_DATE only when you need date ATTRIBUTES (day of week, month name, fiscal year, etc.) not in the source view.

When DIM_DATE is kept:
  Column mapping: DateValue -> DateValue
  Join: CAST(DD.DateValue as date) = CAST(<source>.date_column as date)

================================================================================
RULE 17: STATUS CODE CONVERSIONS
================================================================================

The old warehouse used integer surrogate keys for status. The new views use descriptive string values.

MEMBERSHIP STATUS (dw.vw_membership.MEMBERSHIP_STATUS):
  The old DIM_MEMBERSHIP_STATUS table is absorbed into vw_membership.
  The column DIMID_MEMBERSHIP_STATUS becomes MEMBERSHIP_STATUS (string):

  OLD                          NEW
  DIMID_MEMBERSHIP_STATUS = 11 -> MEMBERSHIP_STATUS = 'OPEN'
  DIMID_MEMBERSHIP_STATUS = 21 -> MEMBERSHIP_STATUS = 'CLOSED'
  DIMID_MEMBERSHIP_STATUS = 51 -> MEMBERSHIP_STATUS = 'CHARGED OFF'

  Example:
    OLD: CASE WHEN DM.DIMID_MEMBERSHIP_STATUS = 11 THEN 'OPEN'...
    NEW: CASE WHEN M.MEMBERSHIP_STATUS = 'OPEN'...

    OLD: AND DIM.DIMID_MEMBERSHIP_STATUS = 11
    NEW: AND M.MEMBERSHIP_STATUS = 'OPEN'

    OLD: AND DIM.DIMID_MEMBERSHIP_STATUS = 21
    NEW: AND M.MEMBERSHIP_STATUS = 'CLOSED'

    OLD: CASE WHEN FM.DIMID_CLOSE_DATE IS NULL, 'Charged Off'...
    NEW: CASE WHEN M.MEMBERSHIP_STATUS = 'CHARGED OFF'...

  If the old query joins to DIM_MEMBERSHIP_STATUS solely for status filtering,
  ELIMINATE that JOIN — the status is already on the view.

ACCOUNT STATUS — SHARES (dw.vw_share.ACCOUNT_STATUS_CODE):
  The old DIM_ACCOUNT_STATUS table is replaced by the ACCOUNT_STATUS_CODE
  column directly on the relevant view (vw_share, vw_loan, etc.).

  For SHARE accounts (vw_share):
  OLD                          NEW
  DIMID_ACCOUNT_STATUS = 11  -> ACCOUNT_STATUS_CODE = 'OPEN'
  DIMID_ACCOUNT_STATUS = 91  -> ACCOUNT_STATUS_CODE = 'CLOSED'
  DIMID_ACCOUNT_STATUS = 153 -> ACCOUNT_STATUS_CODE = 'CHARGED OFF'

  Examples:
    OLD: WHERE FA.DIMID_ACCOUNT_STATUS = 11
    NEW: WHERE S.ACCOUNT_STATUS_CODE = 'OPEN'

    OLD: AND DSA.DIMID_ACCOUNT_STATUS >= 91
    NEW: AND S.ACCOUNT_STATUS_CODE = 'CLOSED'

  This also replaces the old pattern of filtering by date sentinel values:
    OLD: WHERE FA.DIMID_ACCOUNT_STATUS = 19000101 AND FA.DIMID_CHARGOFF_DATE = 19000101
    NEW: WHERE S.ACCOUNT_STATUS_CODE = 'OPEN'

  If the old query JOINs to DIM_ACCOUNT_STATUS solely for status filtering,
  ELIMINATE that JOIN — the status is already on the view.

  For LOAN accounts (vw_loan):
  OLD                          NEW
  DIMID_ACCOUNT_STATUS = 11  -> ACCOUNT_STATUS_CODE = 'OPEN'
  DIMID_ACCOUNT_STATUS = 91  -> ACCOUNT_STATUS_CODE = 'CLOSED'

...
"""

# COMMAND ----------

# PASTE YOUR T-SQL QUERY BELOW (between the triple quotes)

tsql_input = """
-- Example: Member share account summary with FICO score banding
-- Demonstrates surrogate key replacement, redundant join elimination,
-- process date filtering, and status code conversion

DECLARE @ProcessDate INT = (SELECT MAX(DIMID_DATE) FROM tkg.DIM_DATE WHERE DateValue <= GETDATE() AND IS_LAST_DAY_OF_MONTH_FLAG = 1)
DECLARE @ProcessDateMonthStart INT = (SELECT ada.TO_PDATE(ada.FROM_PDATE(@ProcessDate), 91))

WITH member_base AS (
  SELECT
    LEFT(DSAT.SHARE_ACCOUNT_ID, 10) AS ACCOUNT_NUMBER,
    COUNT(DISTINCT DIMID_TRANSACTION_CODE) AS PAYCHECK_MEMBER_COUNT,
    COUNT(DIMID_TRANSACTION_POSTED_DATE) AS PAYCHECK_COUNT_BY_DATE,
    COUNT(DISTINCT DSAT.SHARE_ACCOUNT_ID) AS PAYCHECK_SHARE_COUNT,
    COUNT(DISTINCT CONCAT(FSAT.DIMID_TRANSACTION_POSTED_DATE)) AS PAYCHECK_UNIQUE_DATES,
    SUM(FSAT.TRANSACTION_AMOUNT) AS TOTAL_PAYCHECK_AMOUNT
  FROM tkg.FACT_SHARE_ACCOUNT_TRANSACTION FSAT
    INNER JOIN tkg.DIM_SHARE_ACCOUNT_TRANSACTION DSAT
      ON DSAT.DIMID_SHARE_ACCOUNT_TRANSACTION = FSAT.DIMID_SHARE_ACCOUNT_TRANSACTION
      AND DSAT.COMMENT_1 = 'TYPE: DIRECT DEP'
    INNER JOIN dtc.DIM_TRANSACTION_CODE DTC
      ON tkg.DIM_SHARE_ACCOUNT_TRANSACTION = FSAT.DIMID_TRANSACTION_CODE
      AND DTC.ACTION_CODE = 'S'
    INNER JOIN tkg.DIM_TRANSACTION_CODE DTC ON tkg.DIM_SHARE_ACCOUNT_TRANSACTION = FSAT.DIMID_TRANSACTION_CODE
    WHERE FSAT.DIMID_TRANSACTION_POSTED_DATE BETWEEN @ProcessDateMonthStart AND @ProcessDate
      AND DTC.SOURCE_CODE IN ('5','B','C','D','9','3032211', '3042100', '3042111', '3042133')
    GROUP BY LEFT(DSAT.SHARE_ACCOUNT_ID, 10)
),

member_detail AS (
  SELECT
    ada.FROM_PDATE(DIMID_PROCESS_DATE) AS PROCESS_DATE,
    DM.MEMBER_GENERATION,
    CASE
      WHEN DM.MEMBER_CITY IN ('FT MYERS', 'FT. MYERS') THEN 'FORT MYERS'
      WHEN DM.MEMBER_CITY IN ('NORTH PORT MYERS', 'N FORT MYERS', 'NORTH FT MYERS', 'N FT MYERS') THEN 'N FORT MYERS'
      WHEN DM.MEMBER_CITY = 'PORT CHARLOTTE' THEN 'PORT CHARLOTTE'
      WHEN DM.MEMBER_CITY = 'BONITA SPGS' THEN 'BONITA SPRINGS'
      WHEN DM.MEMBER_CITY IN ('LEHIGH ACRES', 'LEHIGH ACRES') THEN 'LEHIGH ACRES'
      ELSE DM.MEMBER_CITY
    END AS MEMBER_CITY,
    LEFT(FM.MEMBER_ZIPCODE, 5) AS MEMBER_ZIPCODE,
    CASE
      WHEN FM.FICO_SCORE >= 720 THEN 'A'
      WHEN FM.FICO_SCORE BETWEEN 670 AND 719 THEN 'B'
      WHEN FM.FICO_SCORE BETWEEN 620 AND 669 THEN 'C'
      WHEN FM.FICO_SCORE BETWEEN 570 AND 619 THEN 'D'
      WHEN FM.FICO_SCORE BETWEEN 1 AND 569 THEN 'E'
      WHEN FM.FICO_SCORE = 0 THEN 'Unknown'
      WHEN FM.FICO_SCORE IS NULL THEN 'Unknown'
      ELSE 'Unknown'
    END AS CREDIT_TIER_LETTER,
    DATEDIFF(YEAR, ada.FROM_PDATE(FM.DIMID_OPENED_AT_DATE), ada.FROM_PDATE(DIMID_PROCESS_DATE)) AS MEMBERSHIP_TENURE_YEARS,
    CASE WHEN FL.ACCOUNT_NUMBER IS NOT NULL THEN 'Y' ELSE 'N' END AS HAS_OPEN_LOAN,
    CASE WHEN FL.LOAN_CATEGORY IS NULL THEN 'No Loans' ELSE FL.LOAN_CATEGORY END AS LOAN_CATEGORY,
    ABS(CHECKSUM(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', DM.MEMBERSHIP_ID)))) AS MEMBERSHIP_ID
  FROM tkg.FACT_MEMBERSHIP FM
    LEFT JOIN tkg.DIM_MEMBERSHIP DM ON DM.DIMID_MEMBERSHIP = FM.DIMID_MEMBERSHIP
    INNER JOIN tkg.DIM_ACCOUNT_NUMBER DA ON DA.ACCOUNT_NUMBER = FM.MEMBERSHIP_ID
    LEFT JOIN tkg.FACT_LOAN_SNAPSHOT FL ON FL.ACCOUNT_NUMBER = DM.MEMBERSHIP_ID AND FL.PROCESS_DATE = FM.DIMID_PROCESS_DATE
      AND FL.LOAN_STATUS = 'OPEN'
  WHERE FM.DIMID_PROCESS_DATE = @ProcessDate
    AND FM.DIMID_CLOSE_DATE = 19000101
    AND FM.IS_ACTIVE_MEMBERSHIP_FLAG = 'Y'
    AND ZIPCODE_COUNTY IN ('Lee', 'Hendry', 'Collier', 'Charlotte')
)

SELECT * FROM member_detail
"""

# COMMAND ----------

tsql_input = tsql_input.strip()

if not tsql_input or tsql_input == "PASTE YOUR T-SQL QUERY HERE":
    print("▲  Paste a T-SQL query into Cell 3, then re-run this cell.")
    dbutils.notebook.exit("No input provided")

print(f"Input query: {len(tsql_input)} characters, {tsql_input.count(chr(10))+1} lines")
print("-" * 80)

# -- Call the model -------------------------------------------------------
response = client.predict(
    endpoint="databricks-claude-sonnet-4",
    inputs={
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user",   "content": f"Convert this T-SQL query to Databricks SQL.\nApply all conversion rules. Return ONLY the converted SQL.\n\nT-SQL Query:\n```sql\n{tsql_input}\n```"},
        ],
        "max_tokens": 8192,
        "temperature": 0.1,
    }
)

# -- Extract the converted SQL from response -----------------------------
# Databricks deployment client returns a dict — inspect structure if needed
# print(response)  # uncomment to debug response format

if isinstance(response, dict):
    # Common formats:
    #   {"message": {"content": "..."}}
    #   {"choices": [{"message": {"content": "..."}, "text": "..."}]}
    #   {"predictions": ["..."]}
    if "choices" in response:
        choice = response["choices"][0]
        if isinstance(choice, dict):
            if "message" in choice:
                converted_sql = choice["message"]["content"]
            elif "text" in choice:
                converted_sql = choice["text"]
            else:
                converted_sql = str(choice)
        else:
            converted_sql = str(choice)
    elif "predictions" in response:
        converted_sql = response["predictions"][0]
    elif "content" in response:
        converted_sql = response["content"]
    else:
        print("▲  Unexpected response format. Full response:")
        print(response)
        dbutils.notebook.exit("Unexpected response format")
else:
    # Object with attribute access
    try:
        converted_sql = response.choices[0].message.content
    except AttributeError:
        converted_sql = str(response)

# -- Clean up: strip markdown fences if the model wraps in ```sql --------
converted_sql = re.sub(r'^```sql\s*', '', converted_sql, flags=re.IGNORECASE)
converted_sql = re.sub(r'^```\s*',    '', converted_sql, flags=re.IGNORECASE)
converted_sql = re.sub(r'\s*```$',    '', converted_sql)
converted_sql = converted_sql.strip()

print("Conversion complete.")
print("=" * 80)
print("Converted SQL:")
print("=" * 80)
print(converted_sql)

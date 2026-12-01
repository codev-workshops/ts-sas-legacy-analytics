/*=====================================================================
  env_overrides_extended.sas — container-only fixes for the extended run
  Applied after the banking golden export, so the banking contract in
  docker/expected/row_counts.csv is unaffected.

  OVR-002  Programs/Reports/customer_profitability.sas (Step 2) groups
           CURATED.DAILY_TRANSACTIONS by CUSTOMER_ID, but that table has
           no CUSTOMER_ID: daily_transaction_processing appends with
           PROC APPEND FORCE, which drops every enrichment column
           (CUSTOMER_ID included). On a real SAS server the step fails
           with "Column CUSTOMER_ID could not be found". To exercise the
           rest of the program, CUSTOMER_ID is re-derived from the
           account master (ORA_DW.CUST_ACCOUNTS) and added to the
           curated history. The PySpark port reproduces the same
           derivation; see migration/docs/migration_decisions.md.
=====================================================================*/
proc sql;
  create table WORK._TXN_CUST as
  select t.*, a.CUSTOMER_ID
  from CURATED.DAILY_TRANSACTIONS t
  left join ORA_DW.CUST_ACCOUNTS a
    on t.ACCOUNT_ID = a.ACCOUNT_ID
  order by t.TRANSACTION_ID;
quit;
data CURATED.DAILY_TRANSACTIONS;
  set WORK._TXN_CUST;
run;
%put NOTE: [OVR-002] CUSTOMER_ID added to CURATED.DAILY_TRANSACTIONS for customer_profitability;

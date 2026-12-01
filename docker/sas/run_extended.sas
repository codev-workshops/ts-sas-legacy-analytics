/*=====================================================================
  run_extended.sas — run the rest of the estate after run_banking.sas
  Runs on top of the banking outputs already in &DATA_ROOT:
    insurance seed -> claims_processing -> policy_valuation
    OVR-002 -> customer_profitability
    Parent-Child-Index (self-contained; WORK outputs kept in HIER)
=====================================================================*/
options dlcreatedir;
libname HIER "&DATA_ROOT/hierarchy";

%include "&REPO_ROOT/Formats/banking_formats.sas";
%include "&REPO_ROOT/Formats/insurance_formats.sas";
%include "&REPO_ROOT/docker/sas/load_insurance_seed.sas";

%include "&REPO_ROOT/Programs/Insurance/claims_processing.sas";
%include "&REPO_ROOT/Programs/Insurance/policy_valuation.sas";

%include "&REPO_ROOT/docker/sas/env_overrides_extended.sas";
%include "&REPO_ROOT/Programs/Reports/customer_profitability.sas";

%include "&REPO_ROOT/Programs/Parent-Child-Index.sas";

%macro keep_hier;
  %local ds i;
  %let ds = source option1 option2 sum1 sum2 dim_acct dim_acct_names fact_stores sum3;
  %do i = 1 %to %sysfunc(countw(&ds));
    data HIER.%scan(&ds, &i); set WORK.%scan(&ds, &i); run;
  %end;
  data HIER.v_dim_acct; set WORK.v_dim_acct; run;
%mend keep_hier;
%keep_hier

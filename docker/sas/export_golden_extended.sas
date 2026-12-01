/*=====================================================================
  export_golden_extended.sas — golden CSVs for the extended run
  Same file naming as export_golden.sas (lib__member.csv). Counts go to
  row_counts_extended.csv so the banking contract stays untouched.
=====================================================================*/
%let GOLDEN_ROOT = %sysget(SAS_GOLDEN_ROOT);
%if %length(&GOLDEN_ROOT) = 0 %then %let GOLDEN_ROOT = &DATA_ROOT/golden;
libname HIER "&DATA_ROOT/hierarchy";

data WORK._COUNTS;
  length TABLE_NAME $41 N_ROWS 8;
  stop;
run;

%macro golden(lib, member);
  proc export data=&lib..&member
       outfile="&GOLDEN_ROOT/%lowcase(&lib)__%lowcase(&member).csv"
       dbms=csv replace;
  run;
  proc sql noprint;
    select count(*) into :_n trimmed from &lib..&member;
    insert into WORK._COUNTS values("&lib..&member", &_n);
  quit;
  %put NOTE: [golden] &lib..&member (&_n rows);
%mend golden;

%golden(STG_INS, CLAIMS_REGISTER)
%golden(STG_INS, CLAIMS_REVIEW_QUEUE)
%golden(STG_INS, FRAUD_ALERTS)
%golden(STG_INS, POLICY_VALUATION)
%golden(REPORTS, LOSS_RATIO_SUMMARY)
%golden(REPORTS, CUSTOMER_PNL)
%golden(REPORTS, SEGMENT_PROFITABILITY)
%golden(REPORTS, BRANCH_PROFITABILITY)
%golden(HIER, OPTION1)
%golden(HIER, OPTION2)
%golden(HIER, SUM1)
%golden(HIER, SUM2)
%golden(HIER, DIM_ACCT)
%golden(HIER, FACT_STORES)
%golden(HIER, V_DIM_ACCT)
%golden(HIER, SUM3)

proc export data=WORK._COUNTS outfile="&GOLDEN_ROOT/row_counts_extended.csv" dbms=csv replace;
run;

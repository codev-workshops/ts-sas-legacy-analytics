/*=====================================================================
  load_insurance_seed.sas — Seed RAW_INS and TERA_DW from Data/csv
  Purpose: Same role as Data/load_seed_data.sas, for the insurance
           programs: policy admin extracts, the daily claims feed and
           the Teradata fraud-indicator table.
  Inputs:  &REPO_ROOT/Data/csv/{raw_ins,teradata_dw}/*.csv
           (regenerate with Data/generate_insurance_seed_data.py)
  Outputs: RAW_INS.POLICIES, RAW_INS.CLAIMS, RAW_INS.PREMIUMS,
           RAW_INS.CLAIMS_FEED_20240131, TERA_DW.FRAUD_INDICATORS
=====================================================================*/
%let CSV_ROOT = &REPO_ROOT/Data/csv;

data RAW_INS.POLICIES(label="Policy Master");
  infile "&CSV_ROOT/raw_ins/POLICIES.csv" dsd dlm=',' firstobs=2 truncover;
  length POLICY_ID $12 CUSTOMER_ID $10 POLICY_TYPE $10 STATUS $10
         RISK_CATEGORY $4 UNDERWRITING_CLASS $2 AGENT_ID $6 BRANCH_CODE $6;
  informat EFFECTIVE_DATE EXPIRATION_DATE date9.;
  format EFFECTIVE_DATE EXPIRATION_DATE date9.
         ANNUAL_PREMIUM SUM_INSURED DEDUCTIBLE dollar18.2;
  input POLICY_ID $ CUSTOMER_ID $ POLICY_TYPE $ STATUS $ EFFECTIVE_DATE
        EXPIRATION_DATE ANNUAL_PREMIUM SUM_INSURED DEDUCTIBLE
        RISK_CATEGORY $ UNDERWRITING_CLASS $ AGENT_ID $ BRANCH_CODE $;
run;

data RAW_INS.CLAIMS(label="Claims History");
  infile "&CSV_ROOT/raw_ins/CLAIMS.csv" dsd dlm=',' firstobs=2 truncover;
  length CLAIM_ID $12 POLICY_ID $12 CLAIM_STATUS $4;
  informat LOSS_DATE date9.;
  format LOSS_DATE date9. INCURRED_AMOUNT PAID_AMOUNT RESERVED_AMOUNT dollar18.2;
  input CLAIM_ID $ POLICY_ID $ LOSS_DATE INCURRED_AMOUNT PAID_AMOUNT
        RESERVED_AMOUNT CLAIM_STATUS $;
run;

data RAW_INS.PREMIUMS(label="Premium Payments");
  infile "&CSV_ROOT/raw_ins/PREMIUMS.csv" dsd dlm=',' firstobs=2 truncover;
  length POLICY_ID $12 PAYMENT_STATUS $10;
  informat PAYMENT_DATE date9.;
  format PAYMENT_DATE date9. PREMIUM_AMOUNT dollar18.2;
  input POLICY_ID $ PAYMENT_DATE PREMIUM_AMOUNT PAYMENT_STATUS $;
run;

data RAW_INS.CLAIMS_FEED_20240131(label="Daily Claims Feed 20240131");
  infile "&CSV_ROOT/raw_ins/CLAIMS_FEED_20240131.csv" dsd dlm=',' firstobs=2 truncover;
  length CLAIM_ID $12 POLICY_ID $12 CLAIMANT_ID $10 COVERAGE_CODE $4 LOSS_CAUSE $20;
  informat LOSS_DATE REPORT_DATE date9.;
  format LOSS_DATE REPORT_DATE date9. CLAIMED_AMOUNT dollar18.2;
  input CLAIM_ID $ POLICY_ID $ CLAIMANT_ID $ LOSS_DATE REPORT_DATE
        CLAIMED_AMOUNT COVERAGE_CODE $ LOSS_CAUSE $;
run;

data TERA_DW.FRAUD_INDICATORS(label="Fraud Indicators");
  infile "&CSV_ROOT/teradata_dw/FRAUD_INDICATORS.csv" dsd dlm=',' firstobs=2 truncover;
  length POLICY_ID $12 CLAIMANT_ID $10 INDICATOR_FLAGS $100;
  informat SCORE_DATE date9.;
  format SCORE_DATE date9.;
  input POLICY_ID $ CLAIMANT_ID $ FRAUD_SCORE INDICATOR_FLAGS $ SCORE_DATE;
run;

%put NOTE: Insurance seed data loaded;

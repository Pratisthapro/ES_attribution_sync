from datetime import date,timedelta
dt=date.today()
final_dt=dt - timedelta(days = 1)
import requests
import json

url = "http://dap-data-sync-orchestrator:80/pipelines/new"

form_data ={
    "name": "",
    "user": "",
    "job_type": "",
    "description": "Attribution pipeline to sync data from sf to es",
    "status": "existing",
    "tags": [
      "l2",
      "Postgres",
      "snowflake"
    ],
    "parameters": {
      "source_type": "snowflake",
      "source_config": {
        "name": "db"
      },
      "destination_type": "elasticsearch",
      "destination_config":{
"ES_URL": "",
"ELASTIC_USER": "",
"ELASTIC_PASSWORD": ""
},
      "index_name": "pd_attribution_sf_v1",
      "doc_type": "_doc",
      "source_table": "pd_attribution",
      "source_schema": "l2",
      "columns": ["ATRDT", "ST", "CTN", "LIS", "MMR_RISK_ADJUSTMENT_FACTOR_A", "PTHCNO", "INPRSQ", "DEFAULT_RISK_FACTOR_CODE", "RX_REBATE", "PCPNPI", "INPCAT", "ATRSD", "CCN", "PIPID", "ENRFLG", "RXCD", "CASFLG", "ORGN", "COVID_FLAG", "FRAILTY_SCORE", "RA_FACTOR_TYPE_CODE", "LN", "DOB", "BFSDCD", "MHAMB", "SNO", "SLN", "MHDN", "ORGID", "INMN", "PLTP", "QTRV", "CLVL1_ID", "LOB", "INPN", "PCPS", "PLID", "SNP", "INPR", "BFMDST", "RID", "ID", "ACOID", "GN", "PTSID", "ATRED", "DOD", "EMPI", "INDOB", "NON_PCP_CAPITATION_AMOUNT", "INGDT", "Z_QTR", "MEDICAL", "MMR_RISK_ADJUSTMENT_FACTOR_B", "HLTSS", "ASFLG", "ELTP", "PRNM", "SLID", "INFN", "PCP_CAPITATION_AMOUNT", "RN", "CDAMB", "PRVID", "CDDN", "MHINPT", "Z_FLAG", "ORGTIN", "VAFLG", "PREPAYMENT_AMOUNT", "CDINP", "INLN", "SLNPI", "FN", "PTSRN", "RCDT", "RXCV", "SSTP", "OREC", "STN", "FRAILTY_INDICATOR", "MN", "PCPSC", "Z_ACTIVE_FLG", "ACTFLG", "PRID", "ACON", "PLNM", "IBNR_AMOUNT", "HF", "ILTSS", "LTI", "SFN", "CT", "DTCV", "BYIND", "STID", "LOB_ID", "PCPATRM", "ATRL", "CLVL1_NAME", "PCPN", "RISK_ADJUSTMENT_AGE_GROUP"],
      "partitions": [
        "col1",
        "col2"
      ],
      "sync_mode": "upsert",
      "update_key": "sno",
      "incremental_key": "ingdt"
    },
    "schedule": {
      "run": "once",
      "interval": "weekly",
      "start_time": "2021-08-11T12:00:00",
      "end_time": "2021-09-19T12:00:00"
    },
    "filters": [{
      "column": "ingdt",
      "operator": "gte",
      "value": f"{final_dt}"
}]
    ,
  "email_sender": "pdm@innovaccer.com",
	"email_recipents": ["neeraj.rathore@innovaccer.com", "rajat.sharma@innovaccer.com", "himanshi.setiya@innovaccer.com", "amandeep.kaur@innovaccer.com", "sagar.aggarwal@innovaccer.com", "shivam.srivastava@innovaccer.com","chandan.kumar@innovaccer.com"]
  }

keys = [
    "user",
    "name",
    "description",
    "tags",
    "parameters.source_type",
    "parameters.destination_type",
    "parameters.source_schema",
    "parameters.source_table",
    "parameters.columns",
    "parameters.sync_mode",
    "schedule.run",
    "schedule.start_time",
]

types = [
    str,
    str,
    str,
    list,
    str,
    str,
    str,
    str,
    list,
    str,
    str,
    str,
]


class Validators:
    def __init__(self, form):
        self.form = form

    def getKeyValue(self, element, keylist):
        if not isinstance(element, dict):
            raise AttributeError("keys_exists() expects dict as first argument.")

        if len(keylist) == 0:
            raise AttributeError(
                "keys_exists() expects at least two arguments, one given."
            )

        _element = element
        for key in keylist:
            try:
                _element = _element[key]
            except KeyError:
                raise KeyError(f"Key not found {key}")
        return _element

    def validate(self, keys, types):
        for idx, key in enumerate(keys):
            keylist = key.split(".")
            try:
                value = Validators.getKeyValue(self, self.form, keylist)
                if type(value) != types[idx]:
                    raise Exception(f"{key} is expected to be of type {types[idx]}")
                if not value:
                    raise Exception(f"{key} cannot be empty")
                if (key == "schedule.run") and (value == "schedule"):
                    run_every_vals = ["hourly", "daily", "weekly", "monthly"]
                    run_every = Validators.getKeyValue(
                        self, self.form, ["schedule", "run_every"]
                    )
                    try:
                        run_every_vals.index(run_every)
                    except:
                        raise Exception("Not a valid value for run_every")
            except KeyError:
                raise


class Runner(object):
    @staticmethod
    def runner(file_object):
        try:
            form_validators = Validators(form=form_data)
            result = form_validators.validate(keys=keys, types=types)
            r = requests.post(url, json=[form_data])
            status = r.status_code
            if status != 200:
                raise Exception(r.content)
            else:
                yield str(r.json()["pipeline_id"])
        except Exception as e:
            raise e
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount
from airflow.sdk import DAG
from datetime import datetime, timedelta

import yaml
import os
import pandas as pd
import logging

from misc import (
    api_update_period,
    decide_ts_update_required,
    load_qa4sm_dotenv,
    log_command,
    api_update_fixtures,
)

# TODO:
# - Change schedule (not daily)
# - Configure URL, token, path etc for different instances?
# - Could split dag for separate image and TS updates?

load_qa4sm_dotenv()  # environment variables loaded from .env file (based on qa4sm.env)
IMAGE = os.environ["C3S_SM_DAG_IMAGE"]
QA4SM_IP_OR_URL = os.environ["QA4SM_IP_OR_URL"]
QA4SM_PORT_OR_NONE = os.environ["QA4SM_PORT_OR_NONE"]
QA4SM_API_TOKEN = os.environ["QA4SM_API_TOKEN"]
QA4SM_DATA_PATH = os.environ["QA4SM_DATA_PATH"]  # On the HOST machine
EMAIL_ON_FAILURE = bool(int(os.environ.get("EMAIL_ON_FAILURE", 0)))

# Source is on the HOST machine (not airflow container), target is in the worker image
#   see also https://stackoverflow.com/questions/31381322/docker-in-docker-cannot-mount-volume
data_mount = Mount(target="/qa4sm/data", source=QA4SM_DATA_PATH, type='bind')

logger = logging.getLogger(__name__)

"""
All versions are added to the list. The dag itself can be 
(de)activated in the GUI afterwards.
`cdr` is the C3S SM CDR version to synchronise: c3s_sm downloads for each
date the latest available sub-version of the CDR (e.g. v202505_1, v202505_2).
`product` is the C3S SM product (combined, active, passive or rzsm). All
variables of the images are transferred to the time series (e.g. rzsm_1, rzsm_2,
rzsm_3, rzsm_4 and rzsm_1m for RZSM).
The keys are used in the DAG IDs (C3S-<key>-Processing). Renaming a key
creates a new DAG in Airflow, the run history stays with the old DAG ID.
"""
DAG_SETUP = {
    'v202505-combined': {
        'cdr': "v202505",
        'product': "combined",
        'img_path': "/qa4sm/data/C3S_combined/C3S_V202505-ext/images/",
        'ts_path': "/qa4sm/data/C3S_combined/C3S_V202505-ext/timeseries/",
        'ext_start_date': "2025-01-01",
        'qa4sm_dataset_id': "70",
    },
    'v202605-combined': {
        'cdr': "v202605",
        'product': "combined",
        'img_path': "/qa4sm/data/C3S_combined/C3S_V202605-ext/images/",
        'ts_path': "/qa4sm/data/C3S_combined/C3S_V202605-ext/timeseries/",
        'ext_start_date': "2026-01-01",
        'qa4sm_dataset_id': "81",
    },
    'v202605-active': {
        'cdr': "v202605",
        'product': "active",
        'img_path': "/qa4sm/data/C3S_active/C3S_A_V202605-ext/images/",
        'ts_path': "/qa4sm/data/C3S_active/C3S_A_V202605-ext/timeseries/",
        'ext_start_date': "2026-01-01",
        'qa4sm_dataset_id': "83",
    },
    'v202605-passive': {
        'cdr': "v202605",
        'product': "passive",
        'img_path': "/qa4sm/data/C3S_passive/C3S_P_V202605-ext/images/",
        'ts_path': "/qa4sm/data/C3S_passive/C3S_P_V202605-ext/timeseries/",
        'ext_start_date': "2026-01-01",
        'qa4sm_dataset_id': "82",
    },
    'v202605-rzsm': {
        'cdr': "v202605",
        'product': "rzsm",
        'img_path': "/qa4sm/data/C3S_rzsm/C3S_RZSM_V202605-ext/images/",
        'ts_path': "/qa4sm/data/C3S_rzsm/C3S_RZSM_V202605-ext/timeseries/",
        'ext_start_date': "2026-01-01",
        'qa4sm_dataset_id': "84",
    },
}


def get_timeranges_from_yml(
        img_yml: str = None,
        ts_yml: str = None,
        ext_start: str = None,
        do_print: bool = False
) -> dict:
    if (img_yml is None) or (not os.path.isfile(img_yml)):
        logging.info(f"No img yml file: {img_yml}")
        img_to = None
    else:
        with open(img_yml, 'r') as stream:
            img_props = yaml.safe_load(stream)
        img_to = pd.to_datetime(img_props['period_to']).to_pydatetime()

    if (ts_yml is None) or (not os.path.isfile(ts_yml)):
        logging.info(f"No ts yml file: {ts_yml}")
        ts_to = None
    else:
        with open(ts_yml, 'r') as stream:
            ts_props = yaml.safe_load(stream)
        ts_to = pd.to_datetime(ts_props['img2ts_kwargs']['enddate']).to_pydatetime()

    if ts_to is not None:
        ts_next = ts_to + timedelta(days=1)
    elif ext_start is not None:
        ts_next = pd.to_datetime(ext_start).to_pydatetime()
    else:
        ts_next = None

    logging.info(f"Images time to: {img_to}")
    logging.info(f"Ts time to: {ts_to}")
    logging.info(f"Ts next: {ts_next}")

    if do_print:
        print("Images time to: ", img_to)
        print("TS time to: ", ts_to)
        print("Ts next: ", ts_next)

    return {'img_to': str(img_to.date() if img_to is not None else None),
            'ts_to': str(ts_to.date()) if ts_to is not None else None,
            'ts_next': str(ts_next.date())}


def _subversion_codes(periods: list) -> dict:
    """
    Expand the subversion periods from a c3s_sm overview.yml file
    ([{'code': 200, 'from': '2026-09-01', 'to': '2026-10-31'}, ...]) into
    {date: code} (daily, also for dekadal / monthly data, as the image and time
    series periods are expanded in the same way).
    """
    codes = {}
    for p in periods or []:
        for d in pd.date_range(p['from'], p['to'], freq='D'):
            codes[d] = int(p['code'])
    return codes


def newer_subversions_available(img_yml: str, ts_yml: str) -> bool:
    """
    True if images within the period of the time series were replaced by a
    newer sub-version (e.g. v202505_2 replaces v202505), i.e. `c3s_sm update_ts`
    would patch the time series. Time series created with c3s_sm < 1.0 contain
    no sub-version information (cannot be patched, False).
    """
    if not (os.path.isfile(img_yml) and os.path.isfile(ts_yml)):
        return False
    with open(img_yml, 'r') as stream:
        img_props = yaml.safe_load(stream)
    with open(ts_yml, 'r') as stream:
        ts_props = yaml.safe_load(stream)
    if ts_props.get('subversion_periods') is None:
        return False
    ts_to = pd.to_datetime(ts_props['img2ts_kwargs']['enddate'])
    img_codes = _subversion_codes(img_props.get('subversion_periods'))
    ts_codes = _subversion_codes(ts_props.get('subversion_periods'))
    newer = [d for d, c in img_codes.items()
             if d <= ts_to and d in ts_codes and c > ts_codes[d]]
    if len(newer) > 0:
        logging.info(f"Newer image sub-versions for {len(newer)} days between "
                     f"{min(newer).date()} and {max(newer).date()}")
    return len(newer) > 0


def decide_c3s_ts_update(img_yml: str, ts_yml: str, ti=None) -> str:
    """
    Update the time series if there are new images (see
    misc.decide_ts_update_required) or if images were replaced by a newer
    sub-version.
    """
    continue_with = decide_ts_update_required(ti=ti)
    if continue_with != "extend_ts" and \
            newer_subversions_available(img_yml, ts_yml):
        continue_with = "extend_ts"
    logging.info(f"Next task (C3S): {continue_with}")
    return continue_with


for name, dag_settings in DAG_SETUP.items():
    cdr = dag_settings['cdr']
    product = dag_settings['product']
    img_path = dag_settings['img_path']
    ts_path = dag_settings['ts_path']
    ext_start_date = dag_settings['ext_start_date']
    qa4sm_id = dag_settings['qa4sm_dataset_id']

    img_yml_file = os.path.join(img_path, 'overview.yml')
    ts_yml_file = os.path.join(ts_path, 'overview.yml')

    with DAG(
            f"C3S-{name}-Processing",
            default_args={
                "depends_on_past": False,
                "email": ["support@qa4sm.eu"],
                "email_on_failure": EMAIL_ON_FAILURE,
                "email_on_retry": False,
                "retries": 1,
                "retry_delay": timedelta(hours=1),
            },
            description="Update C3S SM image data",
            schedule=timedelta(weeks=1),
            start_date=datetime(2026, 10, 1),
            catchup=False,  # avoid duplicate processing
            tags=["c3s_sm", "download"],
    ) as dag:
        # Check data setup -----------------------------------------------------
        _task_id = "verify_dir_available"
        _command = bash_command = f"bash -c '[ -d \"{img_path}\" ] && [ -d \"{ts_path}\" ] || exit 1'"
        _doc = f"""
        Check if the data store is mounted, chck if {img_path} and {ts_path} exist.
        """
        logger.info(f"Running Container Command in {IMAGE}: {_command}")
        # start container with sudo?
        verify_dir_available = DockerOperator(
            task_id=_task_id,
            image=IMAGE,
            container_name=f'task__c3s_sm__{_task_id}_{name}',
            privileged=True,
            command=_command,
            mounts=[data_mount],
            force_pull=True,  # make sure the image is pulled once the start of the pipeline
            auto_remove="force",
            mount_tmp_dir=False,
            docker_url='tcp://docker-proxy:2375',
            on_execute_callback=log_command,
            doc=_doc
        )

        _task_id = "verify_qa4sm_reachable"
        _command = f"(set -e; nc -z -v {QA4SM_IP_OR_URL} {QA4SM_PORT_OR_NONE if QA4SM_PORT_OR_NONE.lower() not in ['none', ''] else 443} 2>&1 | grep -q 'succeeded' && echo 'OK') || exit 1"
        _doc = f"""
        Check if qa4sm is reachable, 0 = success, 1 = fail
        """
        logger.info(f"Running Container Command in {IMAGE}: {_command}")
        verify_qa4sm_available = BashOperator(
            task_id=_task_id,
            bash_command=_command,
            on_execute_callback=log_command,
            doc=_doc
        )

        # CDS Image Download----------------------------------------------------
        _task_id = f'update_images'
        _command = f"""bash -c 'if [ -n "$(find {img_path} -name "*.nc" -print -quit)" ]; then """ \
                   f"""c3s_sm update_img {img_path} --cds_token {os.environ['CDS_TOKEN']}; else """ \
                   f"""c3s_sm download {img_path} -s {ext_start_date} -v {cdr} -p {product} --freq daily --cds_token {os.environ['CDS_TOKEN']}; fi'"""
        _doc = f"""
        Synchronise the local images with CDR {cdr} ({product}) on the CDS. If there are
        local images, `c3s_sm update_img` downloads all new images after the
        last local image, and images that were replaced on the CDS by a newer
        sub-version of the CDR (e.g. v202505_2 replaces v202505). Replaced files
        are kept, the newest sub-version is used for the time series.
        If there are no local images yet, all images from {ext_start_date} are
        downloaded (for each date the latest sub-version of {cdr}).
        """
        logger.info(f"Running Container Command in {IMAGE}: {_command}")
        # https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/_api/airflow/providers/docker/operators/docker/index.html
        update_images = DockerOperator(
            task_id=_task_id,
            image=IMAGE,
            container_name=f'task__c3s_sm__{_task_id}_{name}',
            privileged=True,
            command=_command,
            mounts=[data_mount],
            auto_remove="force",
            timeout=3600 * 2,
            mount_tmp_dir=False,
            on_execute_callback=log_command,
            docker_url='tcp://docker-proxy:2375',
            doc=_doc,
        )

        # Get current time series coverage -------------------------------------
        _task_id = "get_img_timeranges"
        _doc = f"""
        Look at time series and image data and infer their covered period.
        """
        get_img_timeranges = PythonOperator(
            task_id=_task_id,
            python_callable=get_timeranges_from_yml,
            op_kwargs={'img_yml': img_yml_file,
                       'ts_yml': ts_yml_file,
                       'ext_start': ext_start_date,
                       'do_print': True},
            multiple_outputs=True,
            do_xcom_push=True,
            on_execute_callback=log_command,
            doc=_doc,
        )

        # Update time series? --------------------------------------------------
        _task_id = "decide_ts_update"
        _doc = f"""
        Compare image period and time series period and decide if update needed
        (new images, or images replaced by a newer sub-version).
        """
        decide_ts_update = BranchPythonOperator(
            task_id=_task_id,
            python_callable=decide_c3s_ts_update,
            op_kwargs={'img_yml': img_yml_file,
                       'ts_yml': ts_yml_file},
            on_execute_callback=log_command,
            doc=_doc,
        )

        # Optional: Update TS --------------------------------------------------
        _task_id = "extend_ts"
        _command = f"""bash -c 'if [ "$(ls -A {os.path.join(ts_path, '*.nc')})" ]; then """ \
                   f"""c3s_sm update_ts {img_path} {ts_path}; else """ \
                   f"""c3s_sm reshuffle {img_path} {ts_path} --land True --imgbuffer 100; fi'"""
        _doc = f"""
        Only runs when a update is required.
        Replace values in the time series for which a newer image sub-version
        is available, and APPEND new images after the last time stamp in the
        time series (`c3s_sm update_ts`). If there are no time series yet,
        they are created (`c3s_sm reshuffle`). If a file is currently being
        used, repurpose will try until it can append to it.
        """
        logger.info(f"Running Container Command in {IMAGE}: {_command}")
        extend_ts = DockerOperator(
            task_id=_task_id,
            image=IMAGE,
            container_name=f'task__c3s_sm__{_task_id}_{name}',
            privileged=True,
            command=_command,
            mounts=[data_mount],
            auto_remove="force",
            timeout=3600 * 2,
            mount_tmp_dir=False,
            on_execute_callback=log_command,
            docker_url='tcp://docker-proxy:2375',
            doc=_doc,
        )

        # Optional: Get updated time range -------------------------------------
        _task_id = "get_ts_timerange"
        _doc = f"""
        Get the current temporal coverage of the time series data
        """
        get_ts_timerange = PythonOperator(
            task_id=_task_id,
            python_callable=get_timeranges_from_yml,
            op_kwargs={'img_yml': None,
                       'ts_yml': ts_yml_file,
                       'ext_start': ext_start_date,
                       'do_print': False},
            multiple_outputs=True,
            do_xcom_push=True,
            trigger_rule="none_failed_min_one_success",
            on_execute_callback=log_command,
            doc=_doc,
        )

        # Optional: Send new time range to QA4SM -------------------------------
        _task_id = "api_update_period"
        _doc = f"""
        Report the latest covered period to the service to update it on the 
        website.
        """
        update_period = PythonOperator(
            task_id=_task_id,
            python_callable=api_update_period,
            op_kwargs={'QA4SM_PORT_OR_NONE': QA4SM_PORT_OR_NONE,
                       'QA4SM_IP_OR_URL': QA4SM_IP_OR_URL,
                       'QA4SM_API_TOKEN': QA4SM_API_TOKEN,
                       'ds_id': qa4sm_id},
            on_execute_callback=log_command,
            doc=_doc,
        )

        # Optional: Update and push fixtures -----------------------------------
        _task_id = "api_update_fixtures"
        _doc = f"""
        Dump the updated periods to fixtures and push to github.
        """
        update_fixtures = PythonOperator(
            task_id=_task_id,
            python_callable=api_update_fixtures,
            op_kwargs={'QA4SM_PORT_OR_NONE': QA4SM_PORT_OR_NONE,
                       'QA4SM_IP_OR_URL': QA4SM_IP_OR_URL,
                       'QA4SM_API_TOKEN': QA4SM_API_TOKEN
                       },
            on_execute_callback=log_command,
            doc=_doc,
        )


        # Always check the current time range again ----------------------------
        _task_id = "finish"
        _doc = f""" 
        Print the current coverages again. This is just a wrap-up task that 
        ALWAYS runs.
        """
        finish = PythonOperator(
            task_id=_task_id,
            on_execute_callback=log_command,
            python_callable=get_timeranges_from_yml,
            op_kwargs={'img_yml': img_yml_file,
                       'ts_yml': ts_yml_file,
                       'ext_start': ext_start_date,
                       'do_print': True},
        )

        # Task Logic
        verify_dir_available >> verify_qa4sm_available >> update_images >> get_img_timeranges >> decide_ts_update
        decide_ts_update >> extend_ts >> get_ts_timerange >> update_period >> update_fixtures >> finish
        decide_ts_update >> get_ts_timerange >> update_period >> update_fixtures >> finish


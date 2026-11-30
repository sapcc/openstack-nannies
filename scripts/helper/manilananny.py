#!/usr/bin/env python
#
# Copyright (c) 2022 SAP SE
# All Rights Reserved.
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.
#

import argparse
import configparser
import os
import sys
import time

from keystoneauth1 import session
from keystoneauth1.identity import v3
from manilaclient.client import Client as ManilaClient
from manilaclient.v2.client import Client as ManilaClientV2

from .netapp_rest import NetAppRestHelper
from .prometheus_exporter import prometheus_http_start


class Nanny:
    """Nanny Base Class

    Nanny initiates a prometheus exporter and starts a loop in run(). Implement
    the business logic in _run() in subclass.
    """

    def __init__(self, config_file, interval, prom_port, dry_run):
        self.config_file = config_file
        self.interval = interval
        self.dry_run = dry_run

        # start prometheus exporter server
        prometheus_http_start(prom_port)

    def _run(self):
        raise Exception("not implemented")

    def run(self):
        while True:
            self._run()
            time.sleep(self.interval)


class ManilaNanny(Nanny):

    def __init__(self, config_file, interval, prom_port=9500, dry_run=False):
        super(ManilaNanny, self).__init__(config_file, interval, prom_port, dry_run)

    def get_manilaclient(self, version="2.7") -> ManilaClientV2:
        """Parse manila config file and create manila client"""
        try:
            parser = configparser.ConfigParser()
            parser.read(self.config_file)
            auth_url = parser.get("keystone_authtoken", "www_authenticate_uri")
            username = parser.get("keystone_authtoken", "username")
            password = parser.get("keystone_authtoken", "password")
            user_domain = parser.get("keystone_authtoken", "user_domain_name")
            prj_domain = parser.get("keystone_authtoken", "project_domain_name")
            prj_name = parser.get("keystone_authtoken", "project_name")
        except Exception as e:
            print(f"ERROR: Parse {self.config_file}: " + str(e))
            sys.exit(2)

        auth = v3.Password(
            username=username,
            password=password,
            user_domain_name=user_domain,
            project_domain_name=prj_domain,
            project_name=prj_name,
            auth_url=auth_url,
        )
        sess = session.Session(auth=auth)
        manila = ManilaClient(version, session=sess)
        return manila

    def get_netapprestclient(self, host):
        username = os.getenv("MANILA_NANNY_NETAPP_API_USERNAME")
        password = self._get_netapp_password(host)
        return NetAppRestHelper(host, username, password)

    # Directory of per-filer manilananny passwords, one file per NetApp host
    # short-name (e.g. stnpca1-st055), projected by the helm chart from the
    # per-filer Vault secrets secrets/<region>/netapp/<shortname>/manilananny.
    NETAPP_PASSWORD_DIR = os.getenv(
        "MANILA_NANNY_NETAPP_PASSWORD_DIR", "/etc/manila/netapp-passwords"
    )

    def _get_netapp_password(self, host):
        """Return the per-filer manilananny password for HOST.

        Reads the credential at <NETAPP_PASSWORD_DIR>/<shortname>, where
        shortname is the host's leading DNS label (matching the Vault path
        secrets/<region>/netapp/<shortname>/manilananny that
        `hammer netapp rotate-password` writes). There is no shared-password
        fallback: that credential is being retired, so a missing or empty
        per-filer secret is a hard error.
        """
        shortname = host.split(".")[0]
        secret_file = os.path.join(self.NETAPP_PASSWORD_DIR, shortname)
        try:
            with open(secret_file) as f:
                password = f.read().strip()
        except OSError as e:
            raise RuntimeError(
                f"No per-filer manilananny password for {shortname} at "
                f"{secret_file}: {e}. Seed it with "
                f"`hammer netapp rotate-password manilananny {shortname}`."
            ) from e
        if not password:
            raise RuntimeError(
                f"Per-filer manilananny password for {shortname} at "
                f"{secret_file} is empty."
            )
        return password


def base_command_parser():
    """Returns a basic command parser, including common args.

    The returned parser can be extended by its add_argument() method.
    """
    default_config_files = os.environ.get('MANILA_NANNY_CONFIG') or ["/etc/manila/manila.conf", "/etc/manila/secrets.conf"]
    default_interval = os.environ.get('MANILA_NANNY_INTERVAL') or 3600
    default_prom_port = os.environ.get('MANILA_NANNY_PROMETHEUS_PORT') or 9000

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", action="append", default=default_config_files, help="configuration file(s)")
    parser.add_argument("--interval", type=float, default=default_interval, help="interval in seconds")
    parser.add_argument("--prom-port", type=int, default=default_prom_port, help="prometheus exporter port")
    return parser

#!/usr/bin/env python
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Authors:
# - Paul Nilsson, paul.nilsson@cern.ch, 2026

"""Unit tests for the output checksum at stage-out when the copytool calculates it itself.

Production incident (PanDA job 7475308084, UKI-LT2-QMUL, 2026-12-14): after the payload ended, the stage-out of an
8.3 GB AOD took 2.5 hours, of which only 7 minutes was the transfer. The pilot first calculated the adler32 checksum
of the file (60 min), and the Rucio upload client then calculated adler32 and md5 of the same file again (90 min).

The rucio copytool now declares ``calculates_checksum``: the pilot skips its own calculation and takes the checksum
from the upload client summary after the upload (it is reported to the server in the file info). If the summary does
not have it, the checksum is calculated from the local file after the upload.
"""

import logging
import os
import zlib
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

from pilot.api.data import StageOutClient
from pilot.common.exception import PilotException
from pilot.control.data import generate_fileinfo
from pilot.copytool import rucio as rucio_copytool
from pilot.info import FileSpec
from pilot.test.test_stageout_attempts import _CopyOutTestCase, _FakeUploadClient, done, failed
from pilot.util.config import config
from pilot.util.tracereport import TraceReport

CONTENT = b'stage-out checksum test data\n' * 100


def adler32_of(data: bytes) -> str:
    """Return the adler32 checksum of the given data, as the pilot formats it.

    Args:
        data: File content.

    Returns:
        Zero-padded hexadecimal checksum.
    """
    return f'{zlib.adler32(data, 1) & 0xffffffff:08x}'


class _FakeCopytool:
    """Copytool module stand-in that records the file specs it is given."""

    require_protocols = False

    def __init__(self, calculates_checksum: bool = None):
        """Create the copytool.

        Args:
            calculates_checksum: Value of the module flag (None: flag not defined, as for most copytools).
        """
        if calculates_checksum is not None:
            self.calculates_checksum = calculates_checksum
        self.checksums_at_copy_out = []

    @staticmethod
    def is_valid_for_copy_out(files: list) -> bool:
        """Accept all files."""
        del files
        return True

    def copy_out(self, files: list, **kwargs) -> list:
        """Record the checksums known when the copytool is called."""
        del kwargs
        self.checksums_at_copy_out = [dict(fspec.checksum) for fspec in files]
        return files


def _infosys() -> SimpleNamespace:
    """Return a minimal info service for the stage-out client."""
    return SimpleNamespace(queuedata=SimpleNamespace(copytools={}), resolve_storage_data=dict)


class _OutputFileTestCase(_CopyOutTestCase):
    """Test case with a real output file in the work directory."""

    def setUp(self):
        """Write the output file."""
        super().setUp()
        self.lfn = 'AOD.53872130._020755.pool.root.1'
        self.path = os.path.join(self.workdir, self.lfn)
        with open(self.path, 'wb') as _file:
            _file.write(CONTENT)

    def output_fspec(self, checksum: dict = None) -> FileSpec:
        """Return the file spec of the output file.

        Args:
            checksum: Checksum known before the stage-out (default: none).

        Returns:
            File spec.
        """
        fspec = self.fspec(lfn=self.lfn)
        fspec.filesize = 0  # let the stage-out client set it from the file
        fspec.checksum = dict(checksum or {})
        return fspec

    def transfer(self, copytool: Any, fspec: FileSpec) -> FileSpec:
        """Stage out the file with StageOutClient.transfer_files().

        Args:
            copytool: Copytool module (or stand-in).
            fspec: File spec.

        Returns:
            The file spec.
        """
        client = StageOutClient(_infosys(), acopytools={'default': ['rucio']})
        client.transfer_files(copytool, [fspec], ['write_lan', 'w', 'default'], workdir=self.workdir)
        return fspec


class TestTransferFilesChecksum(_OutputFileTestCase):
    """StageOutClient.transfer_files() only calculates the checksum when the copytool does not."""

    def test_copytool_calculates_checksum(self):
        """No local calculation; the copytool gets the file without a checksum."""
        copytool = _FakeCopytool(calculates_checksum=True)
        with patch('pilot.api.data.calculate_checksum') as calculate:
            self.transfer(copytool, self.output_fspec())
        calculate.assert_not_called()
        self.assertEqual(copytool.checksums_at_copy_out, [{}])

    def test_copytool_without_flag(self):
        """Copytools without the flag get the checksum calculated by the pilot, as before."""
        copytool = _FakeCopytool()
        fspec = self.transfer(copytool, self.output_fspec())
        self.assertEqual(fspec.checksum, {config.File.checksum_type: adler32_of(CONTENT)})
        self.assertEqual(copytool.checksums_at_copy_out, [{config.File.checksum_type: adler32_of(CONTENT)}])

    def test_flag_false(self):
        """A flag set to False also gets the checksum calculated by the pilot."""
        copytool = _FakeCopytool(calculates_checksum=False)
        fspec = self.transfer(copytool, self.output_fspec())
        self.assertEqual(fspec.checksum, {config.File.checksum_type: adler32_of(CONTENT)})

    def test_known_checksum_is_kept(self):
        """A checksum known before the stage-out is neither recalculated nor dropped."""
        copytool = _FakeCopytool()
        with patch('pilot.api.data.calculate_checksum') as calculate:
            fspec = self.transfer(copytool, self.output_fspec({config.File.checksum_type: '12345678'}))
        calculate.assert_not_called()
        self.assertEqual(fspec.checksum, {config.File.checksum_type: '12345678'})

    def test_filesize_is_set(self):
        """The file size is still set from the file when the checksum is skipped."""
        fspec = self.transfer(_FakeCopytool(calculates_checksum=True), self.output_fspec())
        self.assertEqual(fspec.filesize, len(CONTENT))

    def test_rucio_copytool_declares_flag(self):
        """The rucio copytool calculates the checksum itself (via the upload client)."""
        self.assertTrue(rucio_copytool.calculates_checksum)


class TestRucioStageOutChecksum(_OutputFileTestCase):
    """The rucio copytool takes the checksum from the upload client (job 7475308084)."""

    def copy_out(self, script: list, summary: bool = True, fspec: FileSpec = None) -> FileSpec:
        """Run the rucio copytool stage-out of the output file, without a checksum known beforehand.

        Args:
            script: One step per upload() call.
            summary: Whether the upload client writes a summary file.
            fspec: File spec (default: the output file without a checksum).

        Returns:
            The file spec.
        """
        _FakeUploadClient.script = script
        fspec = fspec or self.output_fspec()
        fspec.surl = self.path
        fspec.filesize = len(CONTENT)
        trace_report = TraceReport(eventType='put_sm', localSite='UKI-LT2-QMUL', remoteSite='UKI-LT2-QMUL_DATADISK',
                                   appid='7475308084', workdir=self.workdir)
        rucio_copytool.copy_out([fspec], trace_report=trace_report, workdir=self.workdir, summary=summary)
        return fspec

    def test_checksum_from_summary(self):
        """The upload client's checksum is used, without reading the file again."""
        with patch.object(rucio_copytool, 'calculate_checksum') as calculate:
            fspec = self.copy_out([done('davs', adler32='6b94420b')])
        calculate.assert_not_called()
        self.assertEqual(fspec.checksum, {config.File.checksum_type: '6b94420b'})
        self.assertEqual(fspec.status, 'transferred')
        self.assertEqual([trace['clientState'] for trace in self.sent_single], ['DONE'])

    def test_checksum_reported_to_server(self):
        """The checksum from the upload client ends up in the file info sent to the server."""
        fspec = self.copy_out([done('davs', adler32='6b94420b')])
        job = SimpleNamespace(outdata=[fspec], logdata=[])
        self.assertEqual(generate_fileinfo(job)[self.lfn]['adler32'], '6b94420b')

    def test_checksum_from_summary_after_retry(self):
        """The checksum of the successful attempt is used."""
        fspec = self.copy_out([failed('first error'), done('davs', adler32='6b94420b')])
        self.assertEqual((fspec.status, fspec.checksum[config.File.checksum_type]), ('transferred', '6b94420b'))

    def test_summary_without_checksum(self):
        """Without a checksum in the summary, it is calculated from the local file after the upload."""
        fspec = self.copy_out([done('davs', adler32='')])
        self.assertEqual(fspec.checksum, {config.File.checksum_type: adler32_of(CONTENT)})
        self.assertEqual(fspec.status, 'transferred')

    def test_without_summary(self):
        """Without a summary file, the checksum is calculated from the local file after the upload."""
        fspec = self.copy_out([done('davs')], summary=False)
        self.assertEqual(fspec.checksum, {config.File.checksum_type: adler32_of(CONTENT)})
        self.assertEqual(fspec.status, 'transferred')

    def test_local_file_gone(self):
        """If the checksum cannot be calculated after the upload, the error is logged and the file stays transferred."""
        os.remove(self.path)
        with self.assertLogs(rucio_copytool.logger, level=logging.ERROR) as logs:
            fspec = self.copy_out([done('davs')], summary=False)
        self.assertIn('the file info sent to the server will not contain a checksum', '\n'.join(logs.output))
        self.assertEqual(fspec.checksum, {})
        self.assertEqual(fspec.status, 'transferred')

    def test_local_checksum_still_verified(self):
        """A checksum known before the upload is still compared with the upload client's."""
        with patch.object(rucio_copytool, 'calculate_checksum') as calculate:
            fspec = self.copy_out([done('davs', adler32='6b94420b')],
                                  fspec=self.output_fspec({config.File.checksum_type: '6b94420b'}))
        calculate.assert_not_called()
        self.assertEqual(fspec.status, 'transferred')

    def test_local_checksum_mismatch(self):
        """A mismatch with a checksum known before the upload still fails the stage-out."""
        with self.assertRaises(PilotException):
            self.copy_out([done('davs', adler32='ffffffff')], fspec=self.output_fspec({config.File.checksum_type: '6b94420b'}))
        self.assertEqual([trace['clientState'] for trace in self.sent_single], ['AD_MISMATCH'])

    def test_local_checksum_and_summary_without_checksum(self):
        """A checksum known before the upload is kept, and not treated as a mismatch, if the summary has none."""
        with patch.object(rucio_copytool, 'calculate_checksum') as calculate:
            fspec = self.copy_out([done('davs', adler32='')], fspec=self.output_fspec({config.File.checksum_type: '6b94420b'}))
        calculate.assert_not_called()
        self.assertEqual((fspec.status, fspec.checksum), ('transferred', {config.File.checksum_type: '6b94420b'}))

    def test_failed_upload_does_not_calculate(self):
        """No checksum is calculated for a file that was not uploaded."""
        with patch.object(rucio_copytool, 'calculate_checksum') as calculate:
            with self.assertRaises(PilotException):
                self.copy_out([failed('first error'), failed('second error', 'davs')])
        calculate.assert_not_called()

    def test_end_to_end_with_stageout_client(self):
        """Through StageOutClient.transfer_files(): one read of the file (by the upload client) instead of two."""
        _FakeUploadClient.script = [done('davs', adler32='6b94420b')]
        fspec = self.output_fspec()
        with patch('pilot.api.data.calculate_checksum') as client_calculate, \
                patch.object(rucio_copytool, 'calculate_checksum') as copytool_calculate:
            client = StageOutClient(_infosys(), acopytools={'default': ['rucio']},
                                    trace_report=TraceReport(eventType='put_sm', workdir=self.workdir))
            client.transfer_files(rucio_copytool, [fspec], ['write_lan', 'w', 'default'], workdir=self.workdir)
        client_calculate.assert_not_called()
        copytool_calculate.assert_not_called()
        self.assertEqual((fspec.status, fspec.checksum), ('transferred', {config.File.checksum_type: '6b94420b'}))

import os
import tempfile
import unittest
import unittest.mock

import stow
import stow.utils
from stow.managers import FS


class Resource:
    name = "fs"
    group = "stow_managers"

    @staticmethod
    def load():
        return FS


class FakeEntryPoints(list):
    def select(self, *, group=None, name=None):
        results = self
        if group is not None:
            results = [ep for ep in results if getattr(ep, "group", None) == group]
        if name is not None:
            results = [ep for ep in results if getattr(ep, "name", None) == name]
        return results


class Test_UtilFunctions(unittest.TestCase):

    def setUp(self) -> None:
        self.pkg_patcher = unittest.mock.patch(
            'stow.manager.manager.entry_points',
            return_value=FakeEntryPoints([Resource()]),
        )
        self.package_iter = self.pkg_patcher.start()

        stow.Manager._clearManagerCache()

    def tearDown(self) -> None:
        self.pkg_patcher.stop()

    def test_findFS(self):

        # Test that this returns the manager class
        managerClass = stow.find("FS")

        # Check that the
        self.assertEqual(managerClass, FS)

        # Check that the package iter was only called once
        self.assertEqual(self.package_iter.call_count, 1)

        # Test that this returns the manager class
        managerClass = stow.find("FS")

        # Check that the
        self.assertEqual(managerClass, FS)

        # Check that the package iter was only called once
        self.assertEqual(self.package_iter.call_count, 1)

    def test_findFails(self):

        with self.assertRaises(ValueError):
            stow.find("Somethingthatdoesntexist")

    def test_connect(self):

        with tempfile.TemporaryDirectory() as directory:
            os.makedirs(os.path.join(directory, "demo"))

            # Create a fs
            manager = stow.connect(manager_name="FS", path=directory)

            # We had to find the manager and return it
            self.assertEqual(self.package_iter.call_count, 1)

            managerB = stow.connect(manager_name="FS", path=directory)

            # Assert that there is caching of the params at the connect level
            self.assertEqual(self.package_iter.call_count, 1)
            self.assertIs(manager, managerB)

            # Create another FS manager
            managerC = stow.connect(manager_name="FS", path=os.path.join(directory, 'submanager'))

            self.assertEqual(self.package_iter.call_count, 1)
            self.assertIsNot(manager, managerC)

    def test_parseURL(self):

        with tempfile.TemporaryDirectory() as directory:
            parsedURL = stow.parseURL(directory)

            self.assertIsInstance(parsedURL.manager, FS)
            self.assertEqual(stow.splitdrive(parsedURL.relpath)[1], stow.splitdrive(directory)[1])

            # self.assertIsInstance(manager, FS)
            # if os.name == 'nt':
            #     self.assertEqual(manager._abspath(manager[relpath].path)[1:], directory[1:])
            # else:
            #     self.assertEqual(manager._abspath(manager[relpath].path), directory)

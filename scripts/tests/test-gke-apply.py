#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import unittest
ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location('gke_apply',ROOT/'scripts/infra/gke-apply.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
def plan(kind,actions,protected=True):return {'resource_changes':[{'address':kind+'.benchmark','type':kind,'change':{'actions':actions,'after':{'deletion_protection':protected}}}]}
class Review(unittest.TestCase):
    def test_scale_allowed(self):self.assertTrue(m.review(plan('google_container_node_pool',['update'])))
    def test_cluster_replacement_rejected(self):
        for teardown in [False,True]:
            with self.assertRaisesRegex(ValueError,'replacement'):m.review(plan('google_container_cluster',['delete','create']),teardown)
    def test_retained_data_never_deleted(self):
        for kind in m.PROTECTED:
            with self.assertRaisesRegex(ValueError,'retained'):m.review(plan(kind,['delete']),True)
    def test_protection_must_be_explicit(self):
        with self.assertRaisesRegex(ValueError,'deletion protection'):m.review(plan('google_container_cluster',['update'],False))
        self.assertTrue(m.review(plan('google_container_cluster',['update'],False),arm_teardown=True))
    def test_compute_stop_allowed(self):self.assertTrue(m.review(plan('google_container_cluster',['delete']),True))
if __name__=='__main__':unittest.main()

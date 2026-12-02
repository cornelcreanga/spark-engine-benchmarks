#!/usr/bin/env python3
"""Review a saved GKE plan's lifecycle boundary before invoking Terraform apply."""
import argparse
import json
from pathlib import Path
import subprocess

ROOT=Path(__file__).resolve().parents[2]
STACK=ROOT/'infrastructure/gke'
PROTECTED={'google_storage_bucket','google_compute_disk','google_artifact_registry_repository'}
EPHEMERAL={'google_container_cluster','google_container_node_pool','google_compute_router_nat','google_compute_router','google_service_account_iam_member'}


def review(plan,teardown=False,arm_teardown=False):
    changed=[]
    for resource in plan.get('resource_changes',[]):
        actions=resource['change']['actions']
        if actions in [['no-op'],['read']]:continue
        kind=resource['type']
        if 'delete' in actions:
            if kind in PROTECTED:raise ValueError('Refusing to delete retained data/catalog/images: '+resource['address'])
            if not teardown or actions!=['delete'] or kind not in EPHEMERAL:
                raise ValueError('Unapproved deletion/replacement: '+resource['address'])
        elif teardown:
            raise ValueError('Teardown must not also create/update resources: '+resource['address'])
        if kind=='google_container_cluster' and 'delete' not in actions:
            if resource['change']['after'].get('deletion_protection') is not True and not arm_teardown:
                raise ValueError('Normal cluster updates must preserve deletion protection')
        changed.append((resource['address'],actions))
    return changed


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('plan',type=Path)
    parser.add_argument('--teardown',action='store_true')
    parser.add_argument('--arm-teardown',action='store_true',help='Allow a reviewed update that disables cluster deletion protection')
    args=parser.parse_args()
    plan=args.plan.resolve(strict=True)
    data=json.loads(subprocess.check_output(['terraform','-chdir='+str(STACK),'show','-json',str(plan)],text=True))
    for address,actions in review(data,args.teardown,args.arm_teardown):print(address,','.join(actions),flush=True)
    subprocess.run(['terraform','-chdir='+str(STACK),'apply','-input=false',str(plan)],check=True)


if __name__=='__main__':main()

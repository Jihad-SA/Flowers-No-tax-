import os
import tempfile
import importlib.util
import sys
from pathlib import Path

os.environ.setdefault('ERP_DATA_DIR', tempfile.mkdtemp(prefix='erp_reports_test_'))
base = Path(__file__).resolve().parent
main_path = base / 'main_erp_deploy_ready.py'
spec = importlib.util.spec_from_file_location('erp_app_report_test', main_path)
mod = importlib.util.module_from_spec(spec)
sys.modules['erp_app_report_test'] = mod
spec.loader.exec_module(mod)

from fastapi.testclient import TestClient
client = TestClient(mod.app)

report_types = [
    'dashboard', 'invoices_history', 'sales', 'purchases', 'purchase_returns',
    'inventory', 'returns', 'pnl', 'customers', 'suppliers', 'supplier_accounts',
    'credit_sales', 'expenses', 'hr', 'employees', 'damages'
]

for report_type in report_types:
    response = client.get('/api/pos/reports/generate', params={'type': report_type})
    assert response.status_code == 200, f'{report_type}: {response.status_code} {response.text}'
    payload = response.json()
    assert payload.get('title'), f'{report_type}: missing title'

print('✅ All report types are supported')

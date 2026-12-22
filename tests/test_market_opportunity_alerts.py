from datetime import date, datetime
import unittest
from unittest.mock import patch

from okx_quant.flash_earn_reminder.convertible_bond_rules import build_convertible_bond_notification
from okx_quant.flash_earn_reminder.models import AppConfig, AppState, Campaign, ConvertibleBondSubscription
from okx_quant.flash_earn_reminder.rules import build_alerts
from okx_quant.market_opportunity_alerts import check_market_opportunities, _reconcile_campaign_identities


def campaign(identity, source, seconds=3600):
    return Campaign(identity, 'STRN', '进行中', '4,000,000 STRN', '', '结束倒计时',
                    '01 时 00 分', seconds, True, False, source)


class OpportunityReminderTest(unittest.TestCase):
    def test_bonds_only_send_in_each_scheduled_hour(self):
        today = date(2026, 12, 21)
        bonds = [ConvertibleBondSubscription('测试', '113071', '783717', today)]
        state = AppState()
        for hour in (9, 11, 13, 15, 21):
            self.assertIsNone(build_convertible_bond_notification(bonds, state, datetime(2026, 12, 21, hour)))
        self.assertIsNotNone(build_convertible_bond_notification(bonds, state, datetime(2026, 12, 21, 10, 15)))
        self.assertIsNone(build_convertible_bond_notification(bonds, state, datetime(2026, 12, 21, 10, 30)))
        self.assertIsNotNone(build_convertible_bond_notification(bonds, state, datetime(2026, 12, 21, 14, 15)))

    def test_zero_countdown_does_not_assert_active_or_send(self):
        events = build_alerts([campaign('p', 'product', 0)], AppConfig(), AppState(), datetime(2026, 12, 22, 6, 33))
        self.assertEqual(events, [])

    def test_sources_reconcile_across_checks_and_new_announcement(self):
        state = AppState(campaign_first_seen_times={'p': '2026-12-21T20:03:00'}, last_alert_times={'p|first_seen': '2026-12-21T20:03:00'})
        product = campaign('p', 'product')
        official = campaign('a', 'https://www.okx.com/help/example')
        result = _reconcile_campaign_identities([product, official], state)
        self.assertEqual([item.campaign_id for item in result], ['a'])
        self.assertIn('a|first_seen', state.last_alert_times)
        self.assertEqual(_reconcile_campaign_identities([campaign('p', 'product')], state)[0].campaign_id, 'a')
        new = _reconcile_campaign_identities([campaign('b', 'https://www.okx.com/help/new')], state)
        self.assertEqual(new[0].campaign_id, 'b')
        self.assertNotIn('b|first_seen', state.last_alert_times)

    def test_email_includes_machine_and_failed_slot_retries(self):
        today = date(2026, 12, 21)
        bonds = [ConvertibleBondSubscription('测试', '113071', '783717', today)]
        messages = []
        def send(subject, body):
            messages.append(body)
            return len(messages) > 1
        with patch('socket.gethostname', return_value='test-machine'), patch('okx_quant.flash_earn_reminder.convertible_bond_client.fetch_convertible_bond_subscriptions', return_value=bonds):
            state, _ = check_market_opportunities({}, send, recipient='', flash_enabled=False, convertible_bond_enabled=True, now=datetime(2026, 12, 21, 10, 0))
            state, _ = check_market_opportunities(state, send, recipient='', flash_enabled=False, convertible_bond_enabled=True, now=datetime(2026, 12, 21, 10, 15))
        self.assertEqual(len(messages), 2)
        self.assertIn('发送机器：test-machine', messages[0])
        self.assertEqual(state['convertible_bond_alert_slots'][today.isoformat()], [10])

    def test_flash_combines_reasons_and_retries_failed_delivery(self):
        sent = []
        def send(subject, body):
            sent.append(body)
            return len(sent) > 1
        with patch('socket.gethostname', return_value='test-machine'), patch('okx_quant.flash_earn_reminder.okx_client.fetch_campaigns', return_value=[campaign('a', 'https://www.okx.com/help/a', 1800)]):
            state, _ = check_market_opportunities({}, send, recipient='', flash_enabled=True, convertible_bond_enabled=False, now=datetime(2026, 12, 21, 20, 0))
            state, _ = check_market_opportunities(state, send, recipient='', flash_enabled=True, convertible_bond_enabled=False, now=datetime(2026, 12, 21, 20, 1))
            check_market_opportunities(state, send, recipient='', flash_enabled=True, convertible_bond_enabled=False, now=datetime(2026, 12, 21, 20, 2))
        self.assertEqual(len(sent), 2)
        self.assertIn('首次被检测到', sent[1])
        self.assertIn('将在 1 小时内结束', sent[1])
        self.assertIn('发送机器：test-machine', sent[1])

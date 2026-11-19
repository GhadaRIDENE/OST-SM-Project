import argparse
import subprocess
import sys
import time

import schedule


def run_batch3():
    print('--- batch 3 started ---')
    for day in ['yesterday', 'today']:
        subprocess.run([sys.executable, '-m', 'batch.batch3_daily_stats', '--day', day], check=False)
<<<<<<< HEAD
=======
        subprocess.run([sys.executable, '-m', 'batch.batch3_clustering'], check=False)
>>>>>>> origin/luka
    print('--- batch 3 finished ---')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--now', action='store_true', help='run once right now')
    parser.add_argument('--every-minutes', type=int, default=0, help='for demos: run every N minutes')
    args = parser.parse_args()
    if args.every_minutes:
        schedule.every(args.every_minutes).minutes.do(run_batch3)
    else:
        schedule.every().day.at('00:10').do(run_batch3)
    if args.now:
        run_batch3()
    print('scheduler is running, press Ctrl+C to stop')
    while True:
        schedule.run_pending()
        time.sleep(1)
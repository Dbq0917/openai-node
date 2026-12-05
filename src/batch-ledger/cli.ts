import { DemoVerificationError, formatDemoReport, runLedgerDemo } from './demo';

interface CliOptions {
  command: 'demo' | 'help';
  dir?: string;
  rows: number;
  json: boolean;
}

const HELP = `用法:
  batch-ledger demo [--dir <台账目录>] [--rows <并发批行数>] [--json]

运行客服离线评分跑批底账的端到端自检：双服务并发不重复投递、半结果重启
换机补缺、重号只认一回、报错隔离重试、作废批不算交齐、台账条目上限驱逐。
不传 --dir 时使用系统临时目录下的新目录。
  batch-ledger help
`;

export function parseCliArgs(argv: readonly string[]): CliOptions {
  const options: CliOptions = { command: 'demo', rows: 20, json: false };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === undefined) {
      break;
    }
    if (arg === '--help' || arg === '-h' || arg === 'help') {
      options.command = 'help';
    } else if (arg === 'demo') {
      options.command = 'demo';
    } else if (arg === '--json') {
      options.json = true;
    } else if (arg === '--dir') {
      const dirValue = argv[index + 1];
      if (dirValue !== undefined) {
        options.dir = dirValue;
      }
      index += 1;
    } else if (arg.startsWith('--dir=')) {
      options.dir = arg.slice('--dir='.length);
    } else if (arg === '--rows') {
      const rowsValue = argv[index + 1];
      if (rowsValue !== undefined) {
        options.rows = Number(rowsValue);
      }
      index += 1;
    } else if (arg.startsWith('--rows=')) {
      options.rows = Number(arg.slice('--rows='.length));
    }
  }
  if (!Number.isInteger(options.rows) || options.rows < 1 || options.rows > 100_000) {
    throw new RangeError('--rows must be an integer between 1 and 100000');
  }
  return options;
}

export async function main(argv: readonly string[] = process.argv.slice(2)): Promise<number> {
  const options = parseCliArgs(argv);
  if (options.command === 'help') {
    process.stdout.write(HELP);
    return 0;
  }

  try {
    const report = await runLedgerDemo(
      options.dir === undefined ? { rows: options.rows } : { dir: options.dir, rows: options.rows },
    );
    if (options.json) {
      process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
    } else {
      process.stdout.write(`${formatDemoReport(report)}\n`);
    }
    return 0;
  } catch (error) {
    if (error instanceof DemoVerificationError) {
      process.stdout.write(`${formatDemoReport(error.report)}\n`);
      process.stderr.write(`demo 自检未通过：${error.message}\n`);
      return 1;
    }
    process.stderr.write(
      `batch-ledger demo 运行失败：${error instanceof Error ? error.message : String(error)}\n`,
    );
    return 1;
  }
}

async function bootstrap(): Promise<void> {
  try {
    process.exitCode = await main();
  } catch (error) {
    process.stderr.write(
      `batch-ledger 启动失败：${error instanceof Error ? error.message : String(error)}\n`,
    );
    process.exitCode = 1;
  }
}

if (require.main === module) {
  void bootstrap();
}

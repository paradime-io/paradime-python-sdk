import os
import signal
import sys
from types import SimpleNamespace

from paradime.cli import dinoai
from paradime.cli.cli import cli


def interrupt(*args, **kwargs):
    os.kill(os.getpid(), signal.SIGINT)


class Chat:
    def __init__(self, history):
        self.first_turn = True

    def prompt(self, label):
        print(label, flush=True)
        if self.first_turn:
            self.first_turn = False
            return "hi"
        interrupt()


if __name__ == "__main__":
    sys.stdin.isatty = lambda: True
    result = SimpleNamespace(agent_session_id="sess1", warning=None)
    agents = SimpleNamespace(trigger_run=lambda **kwargs: result)
    dinoai.get_cli_client_or_exit = lambda: SimpleNamespace(dinoai_agents=agents)
    dinoai.PromptSession = Chat
    dinoai._StepFeed.read = interrupt
    cli()

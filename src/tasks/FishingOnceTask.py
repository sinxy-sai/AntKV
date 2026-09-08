from ok import BaseTask


class FishingOnceTask(BaseTask):
    """Execute one fixed fishing cycle."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.name = "Fishing Once"
        self.description = (
            "Select the fishing rod, cast toward the water, and reel once."
        )

        self.default_config.update({
            "Rod Slot": "1",
            "Cast Wait": 1.5,
            "Reel Duration": 6.0,
            "Look Up Amount": 0.12,
            "Look Up Steps": 5,
            "Look Up Step Delay": 0.05,
        })

        self.config_description.update({
            "Rod Slot": "Keyboard slot used for the fishing rod. 鱼竿所在的物品栏按键。",
            "Cast Wait": "Seconds to wait after casting. 抛竿后等待鱼钩入水的秒数。",
            "Reel Duration": "Seconds to hold the left mouse button. 按住鼠标左键收线的秒数。",
            "Look Up Amount": (
                "Relative vertical movement used to raise the view. "
                "抬高视角使用的相对垂直移动量。"
            ),
            "Look Up Steps": "Number of small view movements. 抬高视角的分段次数。",
            "Look Up Step Delay": (
                "Delay between view movements. 每次抬高视角之间的间隔秒数。"
            ),
        })

        self.config_type.update({
            "Cast Wait": {"min": 0.0, "max": 60.0, "step": 0.1},
            "Reel Duration": {"min": 0.1, "max": 120.0, "step": 0.1},
            "Look Up Amount": {"min": 0.0, "max": 0.5, "step": 0.01},
            "Look Up Steps": {"min": 1, "max": 30},
            "Look Up Step Delay": {"min": 0.0, "max": 2.0, "step": 0.01},
        })

    def run(self):
        rod_slot = self.config.get("Rod Slot", "1")
        cast_wait = self.config.get("Cast Wait", 1.5)
        reel_duration = self.config.get("Reel Duration", 6.0)
        look_up_amount = self.config.get("Look Up Amount", 0.12)
        look_up_steps = max(1, self.config.get("Look Up Steps", 5))
        look_up_step_delay = self.config.get("Look Up Step Delay", 0.05)

        self.ensure_in_front()

        self.info_set("State", "Selecting rod")
        self.send_key(rod_slot)
        self.sleep(0.3)

        self.info_set("State", "Casting")
        self.move_relative(0.5, 0.5)

        self.mouse_down(key="right")
        try:
            for step in range(1, look_up_steps + 1):
                y = 0.5 - look_up_amount * step / look_up_steps
                self.move_relative(0.5, y)
                self.sleep(look_up_step_delay)
        finally:
            self.mouse_up(key="right")

        self.info_set("State", "Waiting for hook")
        self.sleep(cast_wait)

        self.info_set("State", "Reeling")
        self.mouse_down(key="left")
        try:
            self.sleep(reel_duration)
        finally:
            self.mouse_up(key="left")

        self.info_set("State", "Finished")
        self.log_info("Fishing cycle finished.")

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
抽籤程式 (Lottery Drawing Program)
支援從名單中隨機抽取中籤者
"""

import random
import sys
import os


class LotteryDrawing:
    """抽籤程式類別"""

    def __init__(self):
        self.participants = []

    def add_participant(self, name):
        """新增參與者"""
        if name and name.strip():
            self.participants.append(name.strip())
            return True
        return False

    def load_from_file(self, filename):
        """從檔案載入參與者名單"""
        try:
            with open(filename, 'r', encoding='utf-8') as f:
                for line in f:
                    self.add_participant(line.strip())
            return True
        except FileNotFoundError:
            print(f"錯誤：找不到檔案 '{filename}'")
            return False
        except Exception as e:
            print(f"讀取檔案時發生錯誤：{e}")
            return False

    def draw(self, num_winners=1, allow_duplicate=False):
        """
        抽籤

        參數:
            num_winners: 中籤人數
            allow_duplicate: 是否允許重複抽中

        回傳:
            中籤者名單
        """
        if not self.participants:
            print("錯誤：沒有參與者！")
            return []

        if num_winners > len(self.participants) and not allow_duplicate:
            print(f"警告：中籤人數({num_winners})超過參與者總數({len(self.participants)})")
            num_winners = len(self.participants)

        if allow_duplicate:
            winners = random.choices(self.participants, k=num_winners)
        else:
            winners = random.sample(self.participants, k=num_winners)

        return winners

    def get_participants_count(self):
        """取得參與者總數"""
        return len(self.participants)

    def list_participants(self):
        """列出所有參與者"""
        return self.participants.copy()


def print_header():
    """列印程式標題"""
    print("=" * 50)
    print("          🎰 抽籤程式 Lottery Drawing 🎰")
    print("=" * 50)
    print()


def main():
    """主程式"""
    print_header()

    lottery = LotteryDrawing()

    # 選擇輸入方式
    print("請選擇輸入方式：")
    print("1. 手動輸入參與者名單")
    print("2. 從檔案讀取參與者名單")

    choice = input("\n請輸入選項 (1 或 2): ").strip()

    if choice == '1':
        # 手動輸入
        print("\n請輸入參與者名單（每行一個名字，輸入空白行結束）：")
        while True:
            name = input("參與者名字: ").strip()
            if not name:
                break
            lottery.add_participant(name)
            print(f"已新增：{name}")

    elif choice == '2':
        # 從檔案讀取
        filename = input("\n請輸入檔案名稱: ").strip()
        if not lottery.load_from_file(filename):
            print("無法載入檔案，改為手動輸入模式")
            print("\n請輸入參與者名單（每行一個名字，輸入空白行結束）：")
            while True:
                name = input("參與者名字: ").strip()
                if not name:
                    break
                lottery.add_participant(name)
                print(f"已新增：{name}")

    else:
        print("無效的選項！")
        return

    # 確認參與者
    total = lottery.get_participants_count()
    if total == 0:
        print("\n沒有參與者，程式結束。")
        return

    print(f"\n目前共有 {total} 位參與者")

    # 詢問是否顯示參與者名單
    show_list = input("是否顯示所有參與者？(y/n): ").strip().lower()
    if show_list == 'y':
        print("\n參與者名單：")
        for i, name in enumerate(lottery.list_participants(), 1):
            print(f"{i}. {name}")

    # 設定抽籤參數
    print("\n" + "=" * 50)
    try:
        num_winners = int(input("請輸入要抽出的中籤人數: ").strip())
        if num_winners <= 0:
            print("中籤人數必須大於 0")
            return
    except ValueError:
        print("無效的數字！")
        return

    allow_dup = input("是否允許重複抽中？(y/n，預設為 n): ").strip().lower()
    allow_duplicate = (allow_dup == 'y')

    # 開始抽籤
    print("\n" + "=" * 50)
    print("🎲 開始抽籤...")
    print("=" * 50)

    winners = lottery.draw(num_winners, allow_duplicate)

    if winners:
        print(f"\n🎉 恭喜以下 {len(winners)} 位中籤者：\n")
        for i, winner in enumerate(winners, 1):
            print(f"   {i}. {winner} ⭐")
        print()

    print("=" * 50)
    print("抽籤結束！")
    print("=" * 50)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n程式已中斷。")
        sys.exit(0)

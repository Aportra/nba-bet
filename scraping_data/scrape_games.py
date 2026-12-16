"""Module for scraping NBA game data and uploading to PostGres."""

import time
import random
import traceback
from datetime import datetime as dt, date
from datetime import timedelta 
import pandas as pd
from scraping_data import utils
from cleaning_data.cleaning_script import clean_current_player_data, clean_current_team_ratings


num_retries = 0


def scrape_current_games(retries, run_date, days_back):
    psql = utils.psql()

    try:
        scrape_date = run_date.date() if isinstance(run_date, dt) else run_date

        month = dt.today().month

        if month >= 10:
            year = dt.today().year
            season = f'{year}-{year+1}'
            api_season = f'{year}-{(year+1) % 100}'
            playoff_cutoff = date(year+1, 4, 13)
        else:
            year = dt.today().year
            season = f'{year-1}-{year}'
            api_season = f'{year-1}-{(year) % 100}'
            playoff_cutoff = date(year, 4, 13)
        print(api_season)
        print(playoff_cutoff)
        if playoff_cutoff >= scrape_date:
            url = {
                f"{season}_uncleaned": f"https://stats.nba.com/stats/leaguegamelog?LeagueID=00&Season={api_season}&SeasonType=Regular%20Season&PlayerOrTeam=T&Counter=0&Sorter=DATE&Direction=DESC"

            }
        else:
            url = {
                f"{season}_uncleaned": f"https://stats.nba.com/stats/leaguegamelog?LeagueID=00&Season={api_season}&SeasonType=Playoffs&PlayerOrTeam=T&Counter=0&Sorter=DATE&Direction=DESC"

            }
        print(url)

        response = utils.establish_requests(url[f"{season}_uncleaned"])
        # print(response.status_code)
        time.sleep(5)

        if response.status_code == 200:
            print('reached')
            # print(response.status_code)
            data = response.json()

            headers = [header.lower() for header in data['resultSets'][0]['headers']]
            rows = data['resultSets'][0]['rowSet']
            df = pd.DataFrame(rows, columns=headers)
            # print(df)
            df = df.drop(columns=['video_available'])
            # print(df[['game_date', 'matchup']])
            df['game_date'] = pd.to_datetime(df['game_date']).dt.date
            # print(df['game_date'])
            psql_table_id = f"2025-2026_team_ratings"
            df = df[df['game_date'] == scrape_date]

            # print(df)

            # Upload team data
            psql.upload_data(df, psql_table_id)
            game_ids = df[df['game_date'] == scrape_date]['game_id'].unique().tolist()
            print(game_ids)
            games = []
            player_adv_games = []

            tables = psql.query("""
            SELECT 
                table_name 
            FROM information_schema.tables 
            WHERE 
                table_schema NOT IN ('pg_catalog', 'information_schema')
                AND table_type = 'BASE TABLE';
            """)
            table_names = tables['table_name'].to_list()
            for game in game_ids:
                print(game)
                game_response = utils.establish_requests(f"https://stats.nba.com/stats/boxscoretraditionalv3?GameID={game}&StartPeriod=0&EndPeriod=14&StartRange=0&EndRange=0&RangeType=0")
                advanced_response = utils.establish_requests(f"https://stats.nba.com/stats/boxscoreadvancedv3?EndPeriod=0&EndRange=0&GameID={game}&RangeType=0&StartPeriod=0&StartRange=0")
                print('game repsonse code',game_response.status_code)
                print('adv response code',advanced_response.status_code)
                game_response = game_response.json()
                print(game_response)
                advanced_response = advanced_response.json()

                utils.send_message(f'{advanced_response}')
                # Home team players
                home_players = game_response['boxScoreTraditional']['homeTeam']['players']
                print(home_players)
                home_advanced_players = advanced_response['boxScoreAdvanced']['homeTeam']['players']
                home_player_adv_stats = pd.json_normalize(home_advanced_players)
                home_df = pd.json_normalize(home_players)

                # Away team players
                away_players = game_response['boxScoreTraditional']['awayTeam']['players']
                print(away_players)
                away_advanced_players = advanced_response['boxScoreAdvanced']['awayTeam']['players']
                away_player_adv_stats = pd.json_normalize(away_advanced_players)
                away_df = pd.json_normalize(away_players)

                #advanced data

                # Add context
                home_df['team'] = game_response['boxScoreTraditional']['homeTeam']['teamTricode']
                away_df['team'] = game_response['boxScoreTraditional']['awayTeam']['teamTricode']

                home_player_adv_stats['game_id'] = game
                away_player_adv_stats['game_id'] = game                # Combine
                print(home_df)
                game_data = pd.concat([home_df, away_df], ignore_index=True) 
                print(game_data)

                advanced_game_data = pd.concat([home_player_adv_stats, away_player_adv_stats], ignore_index=True)

                advanced_game_data['game_id'] = int(game)

                rename_map = {
                    'personId': 'player_id',
                    'statistics.minutes': 'min',
                    'statistics.fieldGoalsMade': 'fgm',
                    'statistics.fieldGoalsAttempted': 'fga',
                    'statistics.fieldGoalsPercentage': 'fg_pct',
                    'statistics.threePointersMade': 'fg3m',
                    'statistics.threePointersAttempted': 'fg3a',
                    'statistics.threePointersPercentage': 'fg3_pct',
                    'statistics.freeThrowsMade': 'ftm',
                    'statistics.freeThrowsAttempted': 'fta',
                    'statistics.freeThrowsPercentage': 'ft_pct',
                    'statistics.reboundsOffensive': 'oreb',
                    'statistics.reboundsDefensive': 'dreb',
                    'statistics.reboundsTotal': 'reb',
                    'statistics.assists': 'ast',
                    'statistics.steals': 'stl',
                    'statistics.blocks': 'blk',
                    'statistics.turnovers': 'to',
                    'statistics.foulsPersonal': 'pf',
                    'statistics.points': 'pts',
                    'statistics.plusMinusPoints': 'plus_minus',
                    'team': 'team_abbreviation'
                }

                print(game_data.columns)
                game_data.rename(columns=rename_map, inplace=True)
                print(game_data.columns)
                game_data['min'] = game_data['min'].apply(lambda x: ''.join(x.split('.000000')) if isinstance(x, str) and '.000000' in x else x)

                adv_rename_map = {col:col.replace('statistics.','') for col in advanced_game_data.columns} 

                advanced_game_data.rename(columns=adv_rename_map,inplace=True)

                game_data['player_name'] = game_data.apply(lambda row: f"{row['firstName']} {row['familyName']}", axis=1)
                game_data['game_id'] = game
                print(game_data)

                games.append(game_data)
                player_adv_games.append(advanced_game_data)
                time.sleep(5)
            full_data = pd.concat(games)
            player_adv_data = pd.concat(player_adv_games)
            # Your desired columns
            desired_columns = [
                'game_id', 'team_abbreviation', 'player_id', 'player_name',
                'min', 'fgm', 'fga', 'fg_pct', 'fg3m', 'fg3a', 'fg3_pct',
                'ftm', 'fta', 'ft_pct', 'oreb', 'dreb', 'reb',
                'ast', 'stl', 'blk', 'to', 'pf', 'pts', 'plus_minus'
            ]

            # Drop all other columns
            full_data = full_data[[col for col in desired_columns if col in full_data.columns]]
            psql_data = full_data.copy()

            full_data.columns = full_data.columns.str.replace('%', '_pct')
            full_data.columns = full_data.columns.str.replace('3', 'three_')
            player_adv_data['personId'] = player_adv_data['personId'].apply(lambda x: int(x))

            if 'to' in full_data.columns:
                full_data.rename(columns={'to': 'turnovers'}, inplace=True)
            df.columns = df.columns.str.replace('%', '_pct')
            df.columns = df.columns.str.replace('3', 'three_')
            if 'to' in df.columns:
                df.rename(columns={'to': 'turnovers'}, inplace=True)
            print(psql_data)
            if len(full_data) > 0:
                print(len(full_data))
                utils.send_message('scraping of new games complete')
                print("Scraping successful.")
                for i in range(0, 3):
                    try:
                        psql.upload_data(psql_data, '2025-2026_uncleaned')
                        if 'player_adv_data' not in table_names:
                            psql.create_table(player_adv_data,'player_adv_data')
                            utils.send_message(f'NBA SCRAPING TABLE CREATED: player_adv_data') 
                            psql.upload_data(player_adv_data,'player_adv_data')
                            utils.send_message(f'NBA SCRAPING UPLOAD COMPLETE: player_adv_data') 
                        else:
                            psql.upload_data(player_adv_data,'player_adv_data')
                        utils.send_message(f'NBA SCRAPING:Upload Complete') 
                        print(run_date)
                        if days_back != 0:
                            days_back -= 1
                            clean_current_player_data(full_data, run_date)
                            clean_current_team_ratings(df)
                            new_run_date = run_date - timedelta(days=1)
                            scrape_current_games(retries, new_run_date, days_back)
                            break
                        else:
                            return df, full_data, run_date
                    except Exception as e:
                        utils.send_message(f'NBA SCRAPING:Upload Failed Retry num: {i+1} Error: {e}') 
                        time.sleep(10)
                        continue
        else:
            print('no games')
            utils.send_message('no games to scrape')
    except Exception as e:
        error_traceback = traceback.format_exc()
        error_message = f"""
        NBA SCRAPING: SCRIPT CRASHED

        The script encountered an error:
        Type: {type(e).__name__}
        Message: {str(e)}

        Full Traceback:
        {error_traceback}
        """
        print(error_message)

        time.sleep(10)
        retries += 1
        if retries < 5:
            utils.send_message(f'NBA SCRAPING: SCRIPT CRASHED {error_message}: retrying #{retries}')
            return scrape_current_games(retries, scrape_date, 0)
        else:
            utils.send_message(f'NBA SCRAPING: SCRIPT CRASHED {error_message}. Exceeded maximum retires')


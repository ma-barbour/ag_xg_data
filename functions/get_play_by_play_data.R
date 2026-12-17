# THIS FUNCTION PULLS PLAY-BY-PLAY DATA FOR A SPECIFIED GAME_ID

.bio_cache <- new.env(parent = emptyenv())

get_play_by_play_data <- function(game_id) {
        
        pbp_url <- paste0("https://api-web.nhle.com/v1/gamecenter/", game_id, "/play-by-play")
        
        pbp_site <- NULL
        attempt <- 1
        max_attempts <- 2
        
        while (attempt <= max_attempts && is.null(pbp_site)) {
                
                pbp_site <- tryCatch({
                        jsonlite::read_json(pbp_url)
                }, error = function(e) {
                        message(paste("Attempt", attempt, "failed fetching play-by-play for game:", game_id))
                        return(NULL)
                })
                
                if (is.null(pbp_site) && attempt < max_attempts) {
                        message("API failure. Waiting 1 minute before retrying...")
                        Sys.sleep(60)
                }
                attempt <- attempt + 1
                
        }
        
        if (is.null(pbp_site)) {
                
                stop(paste("UPDATE ABORTED: NHL API connection failed for game:", game_id))
                
        }
        
        season <- pbp_site[["season"]]
        date <- as.Date(pbp_site[["gameDate"]])
        away_team <- pbp_site[["awayTeam"]][["abbrev"]]
        away_team_id <- pbp_site[["awayTeam"]][["id"]]
        home_team <- pbp_site[["homeTeam"]][["abbrev"]]
        home_team_id <- pbp_site[["homeTeam"]][["id"]]
        
        players <- pbp_site[["rosterSpots"]] |>
                tibble::tibble() |>
                tidyr::unnest_wider(1) |>
                tidyr::unnest_wider(firstName, names_sep = "_") |>
                tidyr::unnest_wider(lastName, names_sep = "_") |>
                dplyr::mutate(player = paste(firstName_default, lastName_default)) |>
                dplyr::select(player_id = playerId,
                              player,
                              position = positionCode,
                              team_id = teamId) |>
                dplyr::mutate(team = dplyr::if_else(team_id == away_team_id, away_team, home_team))
        
        goalie_ids <- players |>
                dplyr::filter(position == "G")
        goalie_ids <- goalie_ids$player_id
        
        # Pull paginated skater bios (cached once per season per day)
        bio_cache_key <- paste0(season, "_", Sys.Date())
        
        if (exists(".bio_cache", mode = "environment") &&
            exists(bio_cache_key, envir = .bio_cache, inherits = FALSE)) {
                
                handedness <- get(bio_cache_key, envir = .bio_cache, inherits = FALSE)
                
        } else {
                
                page_size <- 100
                start <- 0
                total_records <- NULL
                all_bio_pages <- list()
                page <- 1
                
                repeat {
                        bio_url <- paste0(
                                "https://api.nhle.com/stats/rest/en/skater/bios?isAggregate=false&isGame=false",
                                "&sort=%5B%7B%22property%22:%22lastName%22,%22direction%22:%22ASC_CI%22%7D,%7B%22property%22:%22skaterFullName%22,%22direction%22:%22ASC_CI%22%7D,%7B%22property%22:%22playerId%22,%22direction%22:%22ASC%22%7D%5D",
                                "&start=", sprintf("%d", start),
                                "&limit=", page_size,
                                "&cayenneExp=gameTypeId=2%20and%20seasonId%3C=", season, "%20and%20seasonId%3E=", season
                        )
                        
                        bio_site <- NULL
                        attempt <- 1
                        
                        while (attempt <= max_attempts && is.null(bio_site)) {
                                bio_site <- tryCatch({
                                        jsonlite::read_json(bio_url)
                                }, error = function(e) {
                                        message(paste("Attempt", attempt, "failed fetching bio data at start =", start, "for season:", season))
                                        return(NULL)
                                })
                                
                                if (is.null(bio_site) && attempt < max_attempts) {
                                        message("NHL API failure. Waiting 1 minute before retrying...")
                                        Sys.sleep(60)
                                }
                                attempt <- attempt + 1
                        }
                        
                        if (is.null(bio_site)) {
                                stop(paste("UPDATE ABORTED: NHL API connection failed fetching BIOs at start =", start, "for season:", season))
                        }
                        
                        if (is.null(total_records) && !is.null(bio_site[["total"]])) {
                                total_records <- as.integer(bio_site[["total"]])
                        }
                        
                        page_data <- bio_site[["data"]]
                        
                        if (length(page_data) == 0) {
                                break
                        }
                        
                        all_bio_pages[[page]] <- page_data
                        start <- start + length(page_data)
                        page <- page + 1
                        
                        if (!is.null(total_records) && start >= total_records) {
                                break
                        }
                        if (is.null(total_records) && length(page_data) < page_size) {
                                break
                        }
                        
                        Sys.sleep(0.2)
                }
                
                if (length(all_bio_pages) == 0) {
                        handedness <- tibble::tibble(player_id = integer(),
                                                     shoots = character())
                } else {
                        handedness <- unlist(all_bio_pages, recursive = FALSE) |>
                                tibble::tibble() |>
                                tidyr::unnest_wider(1) |>
                                dplyr::select(player_id = playerId,
                                              shoots = shootsCatches) |>
                                dplyr::distinct(player_id, .keep_all = TRUE)
                }
                
                if (exists(".bio_cache", mode = "environment") && nrow(handedness) > 0) {
                        assign(bio_cache_key, handedness, envir = .bio_cache)
                }
        }
        
        players <- players |>
                dplyr::left_join(handedness, by = "player_id")
        players$shoots <- dplyr::if_else(is.na(players$shoots) == TRUE, "G", players$shoots)
        
        pbp_data <- pbp_site[["plays"]] |>
                tibble::tibble() |>
                tidyr::unnest_wider(1) |>
                tidyr::unnest_wider(periodDescriptor) |>
                tidyr::unnest_wider(details, names_sep = "_")
        
        pbp_data <- pbp_data |>
                dplyr::mutate(game_id = game_id,
                              season = season,
                              date = date,
                              away_team = away_team,
                              away_team_id = away_team_id,
                              home_team = home_team,
                              home_team_id = home_team_id)
        
        pbp_data$period <- pbp_data$number
        
        pbp_data$timeInPeriod <- lubridate::ms(pbp_data$timeInPeriod)
        pbp_data$timeInPeriod <- lubridate::period_to_seconds(pbp_data$timeInPeriod)
        pbp_data$game_time_s <- ((pbp_data$period - 1) * 1200) + pbp_data$timeInPeriod
        pbp_data$game_time_s <- ifelse(pbp_data$game_time_s == 4800, NA, pbp_data$game_time_s)
        pbp_data$game_time_s <- as.integer(pbp_data$game_time_s)
        
        pbp_data <- pbp_data |>
                dplyr::filter(!(typeDescKey %in% c("game-end", 
                                                   "period-start",
                                                   "period-end",
                                                   "shootout-complete")))
        
        pbp_data <- pbp_data |>
                dplyr::arrange(game_time_s, sortOrder)
        
        pbp_data$situationCode <- dplyr::if_else(is.na(pbp_data$situationCode) == TRUE, 
                                                 dplyr::lag(pbp_data$situationCode, n = 1),
                                                 pbp_data$situationCode)
        pbp_data$situationCode <- dplyr::if_else(is.na(pbp_data$situationCode) == TRUE, 
                                                 dplyr::lag(pbp_data$situationCode, n = 2),
                                                 pbp_data$situationCode)
        pbp_data$situationCode <- dplyr::if_else(is.na(pbp_data$situationCode) == TRUE, 
                                                 dplyr::lead(pbp_data$situationCode, n = 1),
                                                 pbp_data$situationCode)
        pbp_data$situationCode <- dplyr::if_else(is.na(pbp_data$situationCode) == TRUE, 
                                                 dplyr::lead(pbp_data$situationCode, n = 2),
                                                 pbp_data$situationCode)
        pbp_data$situationCode <- dplyr::if_else(is.na(pbp_data$situationCode) == TRUE, 
                                                 "1551", 
                                                 pbp_data$situationCode)
        
        pbp_data$event_type <- pbp_data$typeDescKey
        pbp_data$event_team_id <- as.integer(pbp_data$details_eventOwnerTeamId)
        pbp_data$event_team_home <- dplyr::if_else(pbp_data$event_team_id == pbp_data$home_team_id, TRUE, FALSE)
        pbp_data$shooter_id <- pbp_data$details_shootingPlayerId
        pbp_data$shooter_id <- dplyr::if_else(pbp_data$event_type == "goal",
                                              pbp_data$details_scoringPlayerId, 
                                              pbp_data$shooter_id)
        pbp_data$shooter_id <- as.integer(pbp_data$shooter_id)
        pbp_data$shooter_id <- dplyr::if_else(pbp_data$event_type == "stoppage", 
                                              dplyr::lag(pbp_data$shooter_id), 
                                              pbp_data$shooter_id)
        
        pbp_data <- pbp_data |>
                dplyr::left_join(players |> dplyr::select(c("shooter_id" = "player_id", "shooter" = "player", "shoots")), by = "shooter_id")
        
        pbp_data$shot_type <- pbp_data$details_shotType
        pbp_data$zone <- pbp_data$details_zoneCode
        pbp_data$x_raw <- pbp_data$details_xCoord
        pbp_data$y_raw <- pbp_data$details_yCoord
        pbp_data$x_period_flip <- dplyr::if_else(pbp_data$period == 2, pbp_data$x_raw * -1, pbp_data$x_raw)
        pbp_data$x_period_flip <- dplyr::if_else(pbp_data$period == 4, pbp_data$x_period_flip * -1, pbp_data$x_period_flip)
        pbp_data$y_period_flip <- dplyr::if_else(pbp_data$period == 2, pbp_data$y_raw * -1, pbp_data$y_raw)
        pbp_data$y_period_flip <- dplyr::if_else(pbp_data$period == 4, pbp_data$y_period_flip * -1, pbp_data$y_period_flip)
        
        mean_home_x <- pbp_data |>
                dplyr::filter(event_team_home == TRUE & (event_type == "shot-on-goal" | event_type == "missed-shot")) |>
                dplyr::select("x_period_flip")
        mean_home_x <- mean(mean_home_x$x_period_flip, na.rm = TRUE)
        
        pbp_data$x_shot <- dplyr::case_when(
                pbp_data$event_team_home == TRUE & mean_home_x < 0 ~ pbp_data$x_period_flip * -1,
                pbp_data$event_team_home == TRUE & mean_home_x > 0 ~ pbp_data$x_period_flip,
                pbp_data$event_team_home == FALSE & mean_home_x > 0 ~ pbp_data$x_period_flip * -1,
                pbp_data$event_team_home == FALSE & mean_home_x < 0 ~ pbp_data$x_period_flip)
        
        pbp_data$y_shot = dplyr::case_when(
                pbp_data$event_team_home == TRUE & mean_home_x < 0 ~ pbp_data$y_period_flip * -1,
                pbp_data$event_team_home == TRUE & mean_home_x > 0 ~ pbp_data$y_period_flip,
                pbp_data$event_team_home == FALSE & mean_home_x > 0 ~ pbp_data$y_period_flip * -1,
                pbp_data$event_team_home == FALSE & mean_home_x < 0 ~ pbp_data$y_period_flip)
        
        pbp_data$x_shot <- dplyr::if_else((pbp_data$x_shot < 0) & (pbp_data$zone == "O"), pbp_data$x_shot * -1, pbp_data$x_shot)
        pbp_data$x_shot <- pbp_data$x_shot - 89
        
        pbp_data$shot_distance <- round(sqrt((pbp_data$x_shot^2) + (pbp_data$y_shot^2)), 1)
        pbp_data$shot_angle <- round(abs(atan((0 - pbp_data$y_shot) / pbp_data$x_shot) * (57.2958)), 1)
        pbp_data$shot_angle <- dplyr::if_else(pbp_data$x_shot > 0, 180 - pbp_data$shot_angle, pbp_data$shot_angle)
        pbp_data$shot_angle <- dplyr::if_else(is.na(pbp_data$shot_angle) == TRUE, 0, pbp_data$shot_angle)
        
        pbp_data$lag_event <- dplyr::lag(pbp_data$event_type)
        
        pbp_data$lag_game_seconds_diff <- dplyr::if_else(
                is.na(dplyr::lag(pbp_data$x_raw)) == FALSE,
                pbp_data$game_time_s - dplyr::lag(pbp_data$game_time_s),
                pbp_data$game_time_s - dplyr::lag(pbp_data$game_time_s, 2))
        
        pbp_data$lag_x_diff <- dplyr::if_else(
                is.na(dplyr::lag(pbp_data$x_raw)) == FALSE,
                abs(pbp_data$x_raw - dplyr::lag(pbp_data$x_raw)),
                abs(pbp_data$x_raw - dplyr::lag(pbp_data$x_raw, 2)))
        
        pbp_data$lag_y_diff <- dplyr::if_else(
                is.na(dplyr::lag(pbp_data$y_raw)) == FALSE,
                abs(pbp_data$y_raw - dplyr::lag(pbp_data$y_raw)),
                abs(pbp_data$y_raw - dplyr::lag(pbp_data$y_raw, 2)))
        
        pbp_data$lag_cross_ice <- dplyr::case_when(
                (is.na(dplyr::lag(pbp_data$y_raw)) == FALSE) & (pbp_data$y_raw > 0) & (dplyr::lag(pbp_data$y_raw) < 0) ~ TRUE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == FALSE) & (pbp_data$y_raw < 0) & (dplyr::lag(pbp_data$y_raw) > 0) ~ TRUE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == FALSE) & (pbp_data$y_raw > 0) & (dplyr::lag(pbp_data$y_raw) > 0) ~ FALSE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == FALSE) & (pbp_data$y_raw < 0) & (dplyr::lag(pbp_data$y_raw) < 0) ~ FALSE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == TRUE) & (pbp_data$y_raw > 0) & (dplyr::lag(pbp_data$y_raw, 2) < 0) ~ TRUE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == TRUE) & (pbp_data$y_raw < 0) & (dplyr::lag(pbp_data$y_raw, 2) > 0) ~ TRUE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == TRUE) & (pbp_data$y_raw > 0) & (dplyr::lag(pbp_data$y_raw, 2) > 0) ~ FALSE,
                (is.na(dplyr::lag(pbp_data$y_raw)) == TRUE) & (pbp_data$y_raw < 0) & (dplyr::lag(pbp_data$y_raw, 2) < 0) ~ FALSE,
                TRUE ~ FALSE)
        
        pbp_data$lag_event <- dplyr::if_else(pbp_data$lag_event == "stoppage", dplyr::lag(pbp_data$event_type, 2), pbp_data$lag_event)
        pbp_data$lag_event <- dplyr::if_else(pbp_data$lag_event == "stoppage", dplyr::lag(pbp_data$event_type, 3), pbp_data$lag_event)
        pbp_data$lag_event <- dplyr::if_else(pbp_data$lag_event == "stoppage", "faceoff", pbp_data$lag_event)
        
        pbp_data$lag_x_diff <- dplyr::if_else(is.na(pbp_data$lag_x_diff) == TRUE, median(pbp_data$lag_x_diff, na.rm = TRUE), pbp_data$lag_x_diff)
        pbp_data$lag_y_diff <- dplyr::if_else(is.na(pbp_data$lag_y_diff) == TRUE, median(pbp_data$lag_y_diff, na.rm = TRUE), pbp_data$lag_y_diff)
        pbp_data$lag_game_seconds_diff <- dplyr::if_else(is.na(pbp_data$lag_game_seconds_diff) == TRUE, median(pbp_data$lag_game_seconds_diff, na.rm = TRUE), pbp_data$lag_game_seconds_diff)
        pbp_data$lag_event <- dplyr::if_else(is.na(pbp_data$lag_event) == TRUE, "faceoff", pbp_data$lag_event)
        
        pbp_data <- pbp_data |>
                dplyr::mutate(away_goalies_oi = as.integer(substr(pbp_data$situationCode, 1, 1)),
                              away_skaters_oi = as.integer(substr(pbp_data$situationCode, 2, 2)),
                              home_skaters_oi = as.integer(substr(pbp_data$situationCode, 3, 3)),
                              home_goalies_oi = as.integer(substr(pbp_data$situationCode, 4, 4))) |>
                dplyr::mutate(away_pp = dplyr::case_when(
                        away_goalies_oi == 1 & away_skaters_oi > home_skaters_oi ~ TRUE,
                        away_goalies_oi == 0 & away_skaters_oi > (home_skaters_oi + 1) ~ TRUE,
                        TRUE ~ FALSE)) |>
                dplyr::mutate(home_pp = dplyr::case_when(
                        home_goalies_oi == 1 & home_skaters_oi > away_skaters_oi ~ TRUE,
                        home_goalies_oi == 0 & home_skaters_oi > (away_skaters_oi + 1) ~ TRUE,
                        TRUE ~ FALSE))
        
        pbp_data <- pbp_data |>
                dplyr::mutate(power_play = dplyr::case_when(
                        (event_team_id == home_team_id) & (home_pp == TRUE) ~ TRUE,
                        (event_team_id == away_team_id) & (away_pp == TRUE) ~ TRUE,
                        TRUE ~ FALSE)) |>
                dplyr::mutate(short_handed = dplyr::case_when(
                        (event_team_id == home_team_id) & (away_pp == TRUE) ~ TRUE,
                        (event_team_id == away_team_id) & (home_pp == TRUE) ~ TRUE,
                        TRUE ~ FALSE))
        
        pbp_data <- pbp_data |>
                dplyr::mutate(against_empty_net = dplyr::case_when(
                        (event_team_id == home_team_id) & (away_goalies_oi == 0) ~ TRUE,
                        (event_team_id == away_team_id) & (home_goalies_oi == 0) ~ TRUE,
                        TRUE ~ FALSE)) |>
                dplyr::mutate(with_empty_net = dplyr::case_when(
                        (event_team_id == home_team_id) & (home_goalies_oi == 0) ~ TRUE,
                        (event_team_id == away_team_id) & (away_goalies_oi == 0) ~ TRUE,
                        TRUE ~ FALSE))
        
        pbp_data$penalty_shot <- dplyr::case_when(
                (pbp_data$home_skaters_oi == 1) & (pbp_data$away_goalies_oi == 1) ~ TRUE,
                (pbp_data$away_skaters_oi == 1) & (pbp_data$home_goalies_oi == 1) ~ TRUE,
                TRUE ~ FALSE)
        
        pbp_data$shot_type <- dplyr::if_else(is.na(pbp_data$shot_type) == TRUE, "unknown", pbp_data$shot_type)
        
        pbp_data$jamming <- dplyr::if_else(
                (pbp_data$period < 5) &
                        ((pbp_data$event_type == "shot-on-goal") | (pbp_data$event_type == "goal")) &
                        (pbp_data$lag_event == "shot-on-goal") &
                        (pbp_data$shooter_id == dplyr::lag(pbp_data$shooter_id)) &
                        (pbp_data$shot_distance <= 10) &
                        (pbp_data$lag_y_diff <= 1) &
                        (pbp_data$lag_game_seconds_diff <= 1) &
                        (pbp_data$x_shot <= 0), TRUE, FALSE)
        
        pbp_data$juicy_rebound <- dplyr::if_else(
                (pbp_data$lag_event == "shot-on-goal") &
                        (pbp_data$lag_y_diff > 2) &
                        (pbp_data$lag_game_seconds_diff <= 3) &
                        (pbp_data$shot_distance < 20) &
                        (pbp_data$x_shot <= 0) &
                        (pbp_data$lag_cross_ice == TRUE), TRUE, FALSE)
        
        pbp_data$regular_rebound <- dplyr::if_else(
                (pbp_data$lag_event == "shot-on-goal") &
                        (pbp_data$lag_game_seconds_diff <= 3) &
                        (pbp_data$shot_distance < 15) &
                        (pbp_data$x_shot <= 0), TRUE, FALSE)
        
        pbp_data$o_zone_cross_ice <- dplyr::if_else(
                (pbp_data$zone == "O") &
                        (pbp_data$lag_cross_ice == TRUE) &
                        (pbp_data$lag_game_seconds_diff <= 4) &
                        (pbp_data$lag_y_diff > 20), TRUE, FALSE)
        
        pbp_data$off_hand <- dplyr::case_when(
                (pbp_data$shoots == "L") & (pbp_data$y_shot < 0) ~ TRUE,
                (pbp_data$shoots == "R") & (pbp_data$y_shot > 0) ~ TRUE,
                TRUE ~ FALSE)
        
        pbp_data$pp_slap <- dplyr::if_else(
                (pbp_data$power_play == TRUE) &
                        (pbp_data$shot_type == "slap") &
                        (pbp_data$against_empty_net == FALSE), TRUE, FALSE)
        
        pbp_data$rush <- dplyr::if_else(
                (pbp_data$zone == "O") &
                        (pbp_data$lag_x_diff > 100) &
                        (pbp_data$lag_game_seconds_diff <= 10) &
                        (pbp_data$shot_distance < 30) &
                        (pbp_data$x_shot <= 0), TRUE, FALSE)
        
        pbp_data$zone = dplyr::if_else(is.na(pbp_data$zone) == TRUE, dplyr::lag(pbp_data$zone), pbp_data$zone)
        pbp_data$zone = dplyr::if_else(is.na(pbp_data$zone) == TRUE, dplyr::lag(pbp_data$zone, 2), pbp_data$zone)
        
        pbp_data$counter_attack <- dplyr::if_else(
                (pbp_data$lag_event == "giveaway" | pbp_data$lag_event == "takeaway") &
                        (dplyr::lag(pbp_data$zone) == "N") &
                        (pbp_data$shot_distance < 35) &
                        (pbp_data$shot_angle < 90) &
                        ((pbp_data$lag_game_seconds_diff > 1) & (pbp_data$lag_game_seconds_diff < 6)) &
                        (pbp_data$event_type == "shot-on-goal" | pbp_data$event_type == "goal"), TRUE, FALSE)
        
        pbp_data$side_wrist <- dplyr::if_else(
                (pbp_data$shot_type == "wrist") &
                        (pbp_data$shot_distance < 30) &
                        (pbp_data$shot_distance > 9) &
                        (pbp_data$shot_angle > 20) &
                        (pbp_data$shot_angle < 65), TRUE, FALSE)
        
        pbp_data$side_snap_slap <- dplyr::if_else(
                (pbp_data$shot_type == "snap" | pbp_data$shot_type == "slap") &
                        (pbp_data$shot_distance < 35) &
                        (pbp_data$shot_distance > 9) &
                        (pbp_data$shot_angle > 20) &
                        (pbp_data$shot_angle < 65) &
                        (pbp_data$off_hand == TRUE), TRUE, FALSE)
        
        try(pbp_data <- pbp_data |> dplyr::mutate(assist_1 = details_assist1PlayerId, .after = "shot_type"), silent = TRUE)
        try(pbp_data <- pbp_data |> dplyr::mutate(assist_2 = details_assist2PlayerId, .after = "assist_1"), silent = TRUE)
        
        pbp_data <- pbp_data |>
                dplyr::select(game_id:side_snap_slap) |>
                dplyr::filter(event_type %in% c("shot-on-goal", "goal", "missed-shot")) |>
                dplyr::filter(period < 5) |>
                dplyr::select(-c("x_period_flip", "y_period_flip", "away_pp", "home_pp"))
        
        pbp_data$event_team_home   <- as.integer(dplyr::if_else(pbp_data$event_team_home == TRUE, 1, 0))
        pbp_data$power_play        <- as.integer(dplyr::if_else(pbp_data$power_play == TRUE, 1, 0))
        pbp_data$short_handed      <- as.integer(dplyr::if_else(pbp_data$short_handed == TRUE, 1, 0))
        pbp_data$against_empty_net <- as.integer(dplyr::if_else(pbp_data$against_empty_net == TRUE, 1, 0))
        pbp_data$with_empty_net    <- as.integer(dplyr::if_else(pbp_data$with_empty_net == TRUE, 1, 0))
        pbp_data$penalty_shot      <- as.integer(dplyr::if_else(pbp_data$penalty_shot == TRUE, 1, 0))
        pbp_data$jamming           <- as.integer(dplyr::if_else(pbp_data$jamming == TRUE, 1, 0))
        pbp_data$juicy_rebound     <- as.integer(dplyr::if_else(pbp_data$juicy_rebound == TRUE, 1, 0))
        pbp_data$regular_rebound   <- as.integer(dplyr::if_else(pbp_data$regular_rebound == TRUE, 1, 0))
        pbp_data$o_zone_cross_ice  <- as.integer(dplyr::if_else(pbp_data$o_zone_cross_ice == TRUE, 1, 0))
        pbp_data$off_hand          <- as.integer(dplyr::if_else(pbp_data$off_hand == TRUE, 1, 0))
        pbp_data$pp_slap           <- as.integer(dplyr::if_else(pbp_data$pp_slap == TRUE, 1, 0))
        pbp_data$rush              <- as.integer(dplyr::if_else(pbp_data$rush == TRUE, 1, 0))
        pbp_data$counter_attack    <- as.integer(dplyr::if_else(pbp_data$counter_attack == TRUE, 1, 0))
        pbp_data$side_wrist        <- as.integer(dplyr::if_else(pbp_data$side_wrist == TRUE, 1, 0))
        pbp_data$side_snap_slap    <- as.integer(dplyr::if_else(pbp_data$side_snap_slap == TRUE, 1, 0))
        
        pbp_data$lag_event <- dplyr::if_else(pbp_data$lag_event == "goal", "faceoff", pbp_data$lag_event)
        
        pbp_data <- pbp_data |>
                dplyr::filter(!is.na(shot_distance))
        
        return(pbp_data)
}